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
  def recognise(context: FailureContext): PartialFunction[Throwable, Failure] =
    // Object storage answering, but no. 401 and 403 are the keys refused — a fix in the
    // credentials, not in the path; anything else, a 404 for a bucket, say, is the store's own
    // answer. The SDK's message already names the status and the service, so it is passed on whole.
    case failed: AwsServiceException if failed.statusCode == 401 || failed.statusCode == 403 =>
      Failure.AccessDenied("storage", Failure.describe(failed))
    case failed: AwsServiceException => Failure.StorageUnreadable(Failure.describe(failed))
    // Object storage not answering at all: no route to the endpoint, or no credentials to sign
    // with. Both are thrown before a request reaches the store.
    case failed: SdkClientException => Failure.StorageUnreadable(Failure.describe(failed))
