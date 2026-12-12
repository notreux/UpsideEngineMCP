# License
This project is a fork of [studio-rust-mcp-server](https://github.com/Roblox/studio-rust-mcp-server), licensed under the MIT License.  
It includes modifications by Reux for compatibility with Upside Engine.  
This project is not affiliated with, sponsored by, or endorsed by Roblox Corporation.

# Upside Engine MCP Server

This repository contains a reference implementation of the Model Context Protocol (MCP) that enables
communication between Roblox Studio via a plugin and [Claude Desktop](https://claude.ai/download) or [Cursor](https://www.cursor.com/).
It consists of the following Rust-based components, which communicate through internal shared
objects.

- A web server built on `axum` that a Studio plugin long polls.
- A `rmcp` server that talks to Claude via `stdio` transport.

When LLM requests to run a tool, the plugin will get a request through the long polling and post a
response. It will cause responses to be sent to the Claude app.

The plugin talks to the server at `localhost:44790`. This is not the port of the Roblox Studio MCP
server this project comes from, so both can be in use at the same time.

**Please note** that this MCP server will be accessed by third-party tools, allowing them to modify
and read the contents of your opened place. Third-party data handling and privacy practices are
subject to their respective terms and conditions.

![Scheme](MCP-Server.png)

The setup process is a short configuration script for Claude Desktop and Cursor. The plugin is not
installed by it: it is the [Upside Engine Plugin](https://create.roblox.com/store/asset/11645918543/Upside-Engine-GUI)
you already have, updated from **Manage Plugins**.

## Tools

| Tool | What it does |
| --- | --- |
| `get_scenes` | Lists the scenes of the place, tells which one is open and whether they can be changed now. |
| `open_scene` | Opens a scene, saving and closing the one that was open. |
| `create_scene` | Creates an empty scene and opens it. |
| `get_scene` | Tells what the open scene has: its objects and a summary of its tiles. |
| `get_tilemaps` | Lists the tilemaps of the plugin, the size of their cells and the names of their tiles. |
| `get_tiles` | Tells where the tiles of the open scene are, as cells and rectangles of the grid. |
| `place_tiles` | Places tiles on the grid of their tilemap, one by one or filling rectangles. |
| `remove_tiles` | Removes the tiles of cells or rectangles. |
| `get_objects` | Tells everything about some objects: properties, tags and their Roblox instance. |
| `create_objects` | Creates objects (sprites, characters, lights, environments...) with their properties. |
| `update_objects` | Changes the name, position, size, properties, tags or environment of objects. |
| `remove_objects` | Removes objects. |

Tiles are placed by column and row, not by pixels: `get_tilemaps` gives the size of a cell. A request
that cannot be done whole is not done at all, and the answer says why. Each tool that changes the
scene is one step of the undo history of Roblox Studio.

## Setup

### Windows Install

This MCP Server supports pretty much any MCP Client but will automatically set up only [Claude Desktop](https://claude.ai/download) and [Cursor](https://www.cursor.com/) if found.

To set up automatically:

1. Ensure you have [Roblox Studio](https://create.roblox.com/docs/en-us/studio/setup), [Upside Engine Plugin](https://create.roblox.com/store/asset/11645918543/Upside-Engine-GUI) and [Claude Desktop](https://claude.ai/download)/[Cursor](https://www.cursor.com/) installed and started at least once.
1. Exit MCP Clients and Roblox Studio if they are running.
1. Download and run the installer:
   1. Go to the [releases](https://github.com/notreux/UpsideEngineMCP/releases) page and
      download the latest release for your platform.
   1. Run the installer.
   1. Restart Claude/Cursor if they are running.
1. In Roblox Studio, open the **MCP** window of the Upside Engine plugin and press **Enable**. It
   stays off until you turn it on, and it is remembered from then on.


### MacOS Install
To install Upside Engine MCP for MacOS you will have to build from source this repository (scroll to see how to build from source)

### Setting up manually

To set up manually add following to your MCP Client config:

```json
{
  "mcpServers": {
    "Upside Engine": {
      "args": [
        "--stdio"
      ],
      "command": "Path-to-downloaded\\upside-engine-mcp.exe"
    }
  }
}
```

### Build from source

To build and install the MCP reference implementation from this repository's source code:

1. Ensure you have [Roblox Studio](https://create.roblox.com/docs/en-us/studio/setup), [Upside Engine Plugin](https://create.roblox.com/store/asset/11645918543/Upside-Engine-GUI) and
   [Claude Desktop](https://claude.ai/download) installed and started at least once.
1. Exit Claude and Roblox Studio if they are running.
1. [Install](https://www.rust-lang.org/tools/install) Rust.
1. Download or clone this repository.
1. Run the following command from the root of this repository.
   ```sh
   cargo run
   ```
   This command carries out the following actions:
      - Builds the Rust MCP server app.
      - Sets up Claude and Cursor to communicate with the MCP server.

After the command completes, the MCP server is ready for your prompts from Claude Desktop, once the
connection is enabled in the **MCP** window of the plugin.

## Verify setup

To make sure everything is set up correctly, follow these steps:

1. In Roblox Studio, click on the **Plugins** tab and open the **MCP** window of the Upside Engine
   plugin. Its button turns the communication with the MCP server on and off.
1. With an MCP client open and the connection enabled, the window says **Connected to the MCP
   server**. While it says that it is waiting for the server, either no MCP client is running, the
   server is older than 1.1.0, or Studio is asking for permission to let the plugin reach localhost.
1. Verify that Claude Desktop is correctly configured by clicking on the hammer icon for MCP tools
   beneath the text field where you enter prompts. This should open a window with the list of
   available Upside Engine tools (`get_scenes`, `place_tiles`...).

**Note**: You can fix common issues with setup by restarting Studio and Claude Desktop. Claude
sometimes is hidden in the system tray, so ensure you've exited it completely.

## Send requests

1. Open a place in Studio, and a scene in the plugin (or ask for one to be created).
1. Type a prompt in Claude Desktop and accept any permissions to communicate with Studio.
1. Verify that the intended action is performed in Studio: the scene shows it, and the **MCP** window
   tells the last request and whether it was done or refused.

A request that Studio does not take in a few seconds fails and is not left waiting: nothing is done
later, when Studio connects.
