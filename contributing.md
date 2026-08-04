# Contributing Guidelines

Thank you for considering contributing to this project! Please follow the guidelines below to ensure a smooth contribution process.

## Getting Started
1. **Fork the Repository**: Click the "Fork" button on the repository’s page.
2. **Clone Your Fork** (the submodules are study references only — they are
   not needed to build or test the forwarder):
   ```sh
   git clone https://github.com/pe1mew/chirpstack-ttn-mqtt-forwarder.git
   cd chirpstack-ttn-mqtt-forwarder
   ```
   Initialise the submodules only when you want to consult the reference
   implementations (`chirpstack-mqtt-forwarder` for the ZMQ side,
   `packet_forwarder` for the TTN protocol side):
   ```sh
   git submodule update --init
   ```
3. **Create a Branch**: Use a descriptive branch name for your changes:
   ```sh
   git checkout -b feature/your-feature-name
   ```
4. **Build and test**:
   - Unit tests run on any platform without the ZeroMQ backend (the mappers,
     protocol types and configuration are fully covered):
     ```sh
     cargo test --no-default-features
     ```
   - The full build (ZeroMQ backend + TLS) targets Linux and needs
     `protobuf-compiler`, `libzmq3-dev`, `pkg-config` and a C++ toolchain —
     or simply:
     ```sh
     docker build -t chirpstack-ttn-mqtt-forwarder .
     ```
   - Changes to the wire protocol must keep `proto/ttn/*.proto` and
     `src/ttn/proto.rs` in sync (see [proto/README.md](proto/README.md) —
     the schema is pinned to the generated code of
     kersing/ttn-gateway-connector; do **not** "update" it from upstream
     proto repositories).

## Making Changes
- Follow the project's coding style and guidelines (`cargo fmt`, keep
  `cargo test --no-default-features` green, add tests for new mappings).
- Keep commits focused and meaningful.
- Write clear commit messages following conventional commit format.
- Update documentation if applicable ([README.md](README.md),
  [design/design.md](design/design.md), [changelog.md](changelog.md)).

## Submitting a Pull Request
1. **Push to Your Fork**:
   ```sh
   git push origin feature/your-feature-name
   ```
2. **Open a Pull Request**:
   - Navigate to the original repository.
   - Click on "New Pull Request".
   - Select your branch and provide a clear description of your changes.

## Code Review Process
- PRs will be reviewed by maintainers.
- Be open to feedback and make necessary changes.
- Ensure your branch is up to date with the latest main branch before merging.

## Reporting Issues
- Check if the issue has already been reported.
- Provide detailed information, including steps to reproduce the issue.
- Use clear and concise language.

## Community Standards
- Follow the [Code of Conduct](code_of_conduct.md).
- Be respectful and collaborative.

Happy Coding! 🚀
