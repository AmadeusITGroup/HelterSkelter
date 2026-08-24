// Sonatype publishing (Maven Central via central.sonatype.com)
addSbtPlugin("org.xerial.sbt" % "sbt-sonatype" % "3.12.2")

// GPG signing — required by Maven Central
addSbtPlugin("com.github.sbt" % "sbt-pgp" % "2.3.1")

// Automated version bump + Git tagging
addSbtPlugin("com.github.sbt" % "sbt-release" % "1.5.0")

// sbt 1 only, see FAQ for 0.13 support
addSbtPlugin("com.github.sbt" % "sbt-ci-release" % "1.12.1")