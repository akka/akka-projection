/*
 * Copyright (C) 2026 Lightbend Inc. <https://akka.io>
 */

package akka.projection.r2dbc

import com.typesafe.config.ConfigFactory
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

class R2dbcProjectionSettingsQuotingSpec extends AnyWordSpec with Matchers {

  private val defaultConfig = ConfigFactory.load().getConfig("akka.projection.r2dbc")

  "R2dbcProjectionSettings" must {

    "quote table names" in {
      val settings = R2dbcProjectionSettings(defaultConfig)
      settings.offsetTableWithSchema shouldBe """ "akka_projection_offset_store" """.trim
      settings.offsetTable shouldBe "akka_projection_offset_store"
    }

    "quote schema and table names, and escape quotes" in {
      val settings = R2dbcProjectionSettings(defaultConfig)
        .withSchema("My Schema")
        .withOffsetTable("Offset\"Store")
        .withTimestampOffsetTable("order")
        .withManagementTable("Management-Table")
      settings.offsetTableWithSchema shouldBe """ "My Schema"."Offset""Store" """.trim
      settings.timestampOffsetTableWithSchema shouldBe """ "My Schema"."order" """.trim
      settings.managementTableWithSchema shouldBe """ "My Schema"."Management-Table" """.trim
    }
  }
}
