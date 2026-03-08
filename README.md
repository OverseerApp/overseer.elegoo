# Elegoo Machine Provider

## Overview

This plugin integrates [Elegoo](https://www.elegoo.com/) 3D printers with Overseer, enabling
real-time monitoring and control via the printer's WebSocket API.

> **Note:** This plugin is currently only known to work with the **Elegoo Centauri** series of
> printers. It may work with other Elegoo machines that use the same WebSocket protocol, but
> this has not been verified.

## Configuration

The only required configuration value is the printer's IP address on your local network
(e.g., `192.168.1.100`). Once configured, the plugin automatically sets up the following:

- **WebSocket connection:** `ws://<ip>/websocket`
- **Webcam stream:** `http://<ip>:3031/video`

## Features

- Real-time machine status monitoring via WebSocket
- Temperature monitoring for the bed and nozzle heaters
- Job control (pause, resume, cancel)
- Progress tracking and time estimation
- Integrated webcam support
