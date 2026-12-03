## Install

Download the archive for your platform and extract it. Then copy the `airbud` binary to a folder on your `PATH`.

**Linux (x86_64):**
```bash
tar -xzf airbud-linux-x86_64.tar.gz
sudo cp airbud/airbud /usr/local/bin/
```

**Linux (ARM64):**
```bash
tar -xzf airbud-linux-aarch64.tar.gz
sudo cp airbud/airbud /usr/local/bin/
```

**macOS (Intel):**
```bash
tar -xzf airbud-macos-intel.tar.gz
sudo cp airbud/airbud /usr/local/bin/
```

**macOS (Apple Silicon):**
```bash
tar -xzf airbud-macos-arm64.tar.gz
sudo cp airbud/airbud /usr/local/bin/
```

The macOS binaries have no Apple signature. If macOS says it can't open `airbud`, remove the quarantine flag that the browser added:
```bash
xattr -d com.apple.quarantine /usr/local/bin/airbud
```

`SHA256SUMS` holds the checksum of each archive. To check a download, run `shasum -a 256 -c SHA256SUMS --ignore-missing` on macOS or `sha256sum -c SHA256SUMS --ignore-missing` on Linux.

## Configuration

Each archive has `config.yaml.example`. Copy it to your config folder and edit it. The [README](https://github.com/corcoran/airbud/blob/@TAG@/README.md#configuration) says where that folder is and what each setting does.
