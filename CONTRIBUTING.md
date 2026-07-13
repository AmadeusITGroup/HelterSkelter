# Contributing to Helter Skelter

Thank you for your interest in contributing! This document explains how to get
started, what to work on, and how to submit your changes.

## Table of Contents

- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [How to Contribute](#how-to-contribute)
- [Development Setup](#development-setup)
- [Coding Standards](#coding-standards)
- [Testing](#testing)
- [Submitting a Pull Request](#submitting-a-pull-request)

---

## Code of Conduct

This project follows the [Contributor Covenant Code of Conduct](CODE_OF_CONDUCT.md).
By participating you agree to abide by its terms.

---

## Getting Started

1. **Browse open issues** — look for issues labelled `good first issue` or `help wanted`.
2. **Open a discussion** before starting large changes — create an issue describing
   what you'd like to do so we can align before you invest time.
3. **Fork** the repository and create a branch off `master`:
   ```
   git checkout -b feat/your-feature-name
   ```

---

## Development Setup

**Prerequisites:**
- JDK 8 or 17
- sbt 1.x
- Apache Spark is a `provided` dependency — it does **not** need to be installed
  locally; the test suite brings it in automatically.

```bash
# Clone your fork
git clone https://github.com/<your-username>/HelterSkelter.git
cd HelterSkelter

# Compile
sbt compile

# Run tests
sbt test
```

---

## Coding Standards

- **Language:** Scala 2.12 / 2.13 (cross-compiled). All code must compile on both versions.
- **Style:** Follow idiomatic Scala; avoid unnecessary mutable state.
- **Compiler flags:** The project enables `-deprecation`, `-feature`, `-unchecked`,
  and `-Xlint` — keep the build warning-free.
- **No new dependencies** without prior discussion in an issue.

---

## Testing

All changes must include tests. The test suite lives in `src/test/scala/`.

```bash
sbt test                        # run all tests
sbt "testOnly io.github.*Spec"  # run a specific spec
```

Cross-version testing (optional locally, enforced on CI):
```bash
sbt +test
```

---

## Submitting a Pull Request

1. Ensure `sbt test` passes locally.
2. Keep commits focused and atomic; squash fixup commits before opening the PR.
3. Fill in the PR template completely.
4. Reference any related issues with `Closes #<number>`.
5. A maintainer will review within a reasonable time and may request changes.

---

## Reporting Bugs

Use the [Bug Report](.github/ISSUE_TEMPLATE/bug_report.md) issue template.
Please include:
- Helter Skelter version
- Scala and Spark versions
- A minimal reproducible example

## Requesting Features

Use the [Feature Request](.github/ISSUE_TEMPLATE/feature_request.md) issue template.
