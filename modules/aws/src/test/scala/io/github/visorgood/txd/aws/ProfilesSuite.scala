// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.aws

import io.github.visorgood.txd.{CatalogRef, Failure, FailureContext}
import software.amazon.awssdk.auth.credentials.{AwsCredentialsProvider, AwsCredentialsProviderChain}
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider
import software.amazon.awssdk.core.exception.SdkClientException
import software.amazon.awssdk.profiles.ProfileFile

import java.nio.file.Files

/** The AWS SDK's default chain can read the profiles people sign in with on a laptop.
  *
  * The profile provider loads the code for an IAM Identity Center profile (`aws sso login`) and a
  * console one (`aws login`) by class name, from SDK modules of their own. Without them it says
  * which module is missing, the chain passes the profile over, and the user hears there are no
  * credentials at all. With them, a profile nobody has signed in to fails for want of a session –
  * which is what these check: the profiles are read, nothing here has signed in, and the user is
  * told to sign in rather than to set keys.
  */
class ProfilesSuite extends munit.FunSuite:

  private val sso =
    """[profile p]
      |sso_session = txd-test
      |sso_account_id = 123456789012
      |sso_role_name = Reader
      |region = eu-central-1
      |[sso-session txd-test]
      |sso_start_url = https://txd-test.awsapps.com/start
      |sso_region = eu-central-1
      |""".stripMargin

  private val console =
    """[profile p]
      |login_session = arn:aws:iam::123456789012:user/txd-test
      |region = eu-central-1
      |""".stripMargin

  /** What resolving the profile `p` of `config` throws, through `wrap` – the provider on its own,
    * or in a chain as the default one holds it.
    */
  private def resolving(config: String, wrap: AwsCredentialsProvider => AwsCredentialsProvider): RuntimeException =
    val file = Files.createTempFile("txd-aws-config", "")
    try
      Files.writeString(file, config)
      val profiles = ProfileFile.builder().content(file).`type`(ProfileFile.Type.CONFIGURATION).build()
      val provider = ProfileCredentialsProvider.builder().profileFile(profiles).profileName("p").build()
      try
        wrap(provider).resolveCredentials()
        fail("resolved credentials for a profile nobody has signed in to")
      catch case failed: RuntimeException => failed
      finally provider.close()
    finally Files.deleteIfExists(file): Unit

  private def readable(config: String) =
    val said = Option(resolving(config, identity).getMessage).getOrElse("")
    assert(!said.contains("class path"), s"a module the profile needs is missing: $said")

  /** What txd tells someone whose chain found nothing but this profile, reading a table by path. */
  private def told(config: String): Failure =
    resolving(config, AwsCredentialsProviderChain.of(_)) match
      case failed: SdkClientException =>
        AwsFailures.recognise(FailureContext("t", CatalogRef.at("s3://bucket/t")))(failed)
      case other => fail(s"not the SDK's: ${other.toString}")

  test("an IAM Identity Center profile is read: its modules, SSO and SSO-OIDC, are in the build") {
    readable(sso)
  }

  test("a console sign-in profile, as `aws login` writes it, is read: Sign-In is in the build") {
    readable(console)
  }

  test("a profile with no session is told to start one, not to set keys") {
    assertEquals(
      told(sso),
      Failure.StorageUnreadable(
        "no AWS credentials: the AWS SSO session has expired, or was never started: run aws sso login"
      )
    )
    assertEquals(
      told(console),
      Failure.StorageUnreadable(
        "no AWS credentials: the aws login session has expired, or was never started: run aws login"
      )
    )
  }
