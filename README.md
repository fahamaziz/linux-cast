# LinuxCast

Native wireless display and screen mirroring for Linux.

LinuxCast is a Rust, GTK4 and libadwaita application for wireless display discovery and desktop mirroring over Wi-Fi Direct.

## Features
- Wi-Fi Direct discovery through NetworkManager
- Desktop capture using XDG ScreenCast and PipeWire
- GStreamer video streaming and H.264 encoding
- Connection and reconnection handling

## Requirements
- NetworkManager and Wi-Fi Direct support
- Compatible wireless display receiver
- XDG Desktop Portal with ScreenCast support
- PipeWire and GStreamer plugins

## Installation
Download the Debian package from GitHub Releases and install with:

    sudo apt install ./linux-cast_0.1.0-2_amd64.deb

## Build
    cargo build --release

## Tests
    cargo test

## License
GPL-3.0-or-later. See LICENSE.

Maintained by Faham Aziz.
