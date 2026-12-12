// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.aws

import io.github.visorgood.txd.{Failure, FailureContext, FailureTranslation}
import software.amazon.awssdk.awscore.exception.AwsServiceException
import software.amazon.awssdk.core.exception.SdkClientException

/** What the AWS SDK throws, in the user's terms.
  *
  * This module is the AWS dependency family (docs/architecture.md, decision 9): Iceberg's
  * `S3FileIO` and the SDK under it now, the SigV4 signer and the Glue catalog later. For now it
  * adds only this translation; the classes themselves reach the tool through Iceberg.
  */
object AwsFailures extends FailureTranslation:
  /** Iceberg's name for the client's region, which `-p` passes as it is. */
  val Region = "client.region"

  /** What a session's keys are told when they have run out. S3 answers it with a 400, not a 403. */
  val Expired = Set("ExpiredToken", "TokenRefreshRequired")

  def recognise(context: FailureContext): PartialFunction[Throwable, Failure] =
    // Keys that worked and stopped: a catalog's vended ones that nothing renewed, or the user's own
    // session. Before the general cases, which would call it unreadable storage.
    case failed: AwsServiceException
        if Option(failed.awsErrorDetails).flatMap(d => Option(d.errorCode)).exists(Expired) =>
      Failure.AccessDenied(
        "storage",
        "the keys have expired: a catalog's are renewed by loading the table again — r on it in explore — " +
          "and your own by renewing your AWS session"
      )
    // Object storage answering, but no. 401 and 403 are the keys refused — a fix in the
    // credentials, not in the path; anything else, a 404 for a bucket, say, is the store's own
    // answer. The SDK's message already names the status and the service, so it is passed on whole.
    case failed: AwsServiceException if failed.statusCode == 401 || failed.statusCode == 403 =>
      Failure.AccessDenied("storage", Failure.describe(failed))
    case failed: AwsServiceException => Failure.StorageUnreadable(Failure.describe(failed))
    // The client's own setup, missing before any request is made — the usual first try at a table
    // by path (R13). The SDK lists every provider it asked; what to set is shorter.
    case failed: SdkClientException if Option(failed.getMessage).exists(_.startsWith("Unable to load region")) =>
      Failure.StorageUnreadable(s"no AWS region: set AWS_REGION, or pass -p ${AwsFailures.Region}=<region>")
    case failed: SdkClientException if Option(failed.getMessage).exists(_.startsWith("Unable to load credentials")) =>
      Failure.StorageUnreadable(
        "no AWS credentials: set AWS_PROFILE or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, " +
          "or pass -p s3.access-key-id=… -p s3.secret-access-key=…"
      )
    // Object storage not answering at all: no route to the endpoint, say. Thrown before a request
    // reaches the store.
    case failed: SdkClientException => Failure.StorageUnreadable(Failure.describe(failed))
