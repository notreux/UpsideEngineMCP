use crate::error::Result;
use axum::extract::Query;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{extract::State, Json};
use color_eyre::eyre::{Error, OptionExt};
use rmcp::{
    handler::server::tool::Parameters,
    model::{
        CallToolResult, Content, Implementation, ProtocolVersion, ServerCapabilities, ServerInfo,
    },
    schemars, tool, tool_handler, tool_router, ErrorData, ServerHandler,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{mpsc, watch, Mutex};
use tokio::time::{Duration, Instant};
use uuid::Uuid;

/// The port the plugin asks at. It is not 44756, the one of the Roblox Studio MCP server this comes
/// from: with the same port, its plugin and this one took the requests of each other when both
/// were in use.
pub const STUDIO_PLUGIN_PORT: u16 = 44790;
const LONG_POLL_DURATION: Duration = Duration::from_secs(15);

/// How long a request waits for Studio to take it. The plugin asks again right after each answer,
/// and at most every 5 seconds while it has not found the server yet.
const PICKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// How long Studio has to answer a request it took. Opening a big scene takes a few seconds.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(120);

/// What the instance that relays to another one adds to those times, so that the one that talks to
/// Studio is the one that gives up first.
const RELAY_MARGIN: Duration = Duration::from_secs(30);

/// The requests the plugin has to know. The plugin sends the number it was made for each time it
/// asks, and one made for a lower number is given nothing: it would not know what to do with it.
const PLUGIN_PROTOCOL: u32 = 2;

/// For how long a plugin that was given nothing is remembered, to tell why nobody took a request.
const OLD_PLUGIN_MEMORY: Duration = Duration::from_secs(40);

const NOT_CONNECTED: &str = "Roblox Studio did not take the request, and it was not left waiting: nothing was done. The user has to open the place in Roblox Studio, open the MCP window of the Upside Engine plugin and press Enable. If it is enabled already and the window says it is waiting for the server, either Studio is asking for permission to let the plugin reach localhost, or the plugin is from before this server and is updated from Manage Plugins.";
const NO_ANSWER: &str = "Roblox Studio took the request but did not answer in time. It may have been done or not: read the scene again before going on.";
const OLD_PLUGIN: &str = "Roblox Studio did not take the request, and it was not left waiting: nothing was done. The Upside Engine plugin that is asking from Roblox Studio is older than this server and would not know the request. The user updates it from Manage Plugins in Roblox Studio.";

const INSTRUCTIONS: &str = "Tools to read and edit the scenes of the Upside Engine plugin for Roblox Studio, a 2D engine. \
Roblox Studio has to be open with the plugin, and its MCP window enabled. \
Start with get_scenes: a scene has to be open (open_scene) before its tiles and objects can be read or changed, and get_scene tells what the open one has. \
Tiles go on a grid. get_tilemaps gives the tilemaps and the names of their tiles; columns grow to the right and rows grow downwards, and both can be negative. \
Objects are placed in pixels, in the same space as the tiles: the cell (column, row) of a tilemap has its center at (column * tile_size, row * tile_size), and x and y are the center of the object. \
Each tool that changes the scene is one step of the undo history of Roblox Studio.";

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct ToolArguments {
    args: ToolArgumentValues,
    id: Option<Uuid>,
}

#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct RunCommandResponse {
    response: String,
    id: Uuid,
    /// The plugin refused the request or failed doing it. Plugins from before this field send none.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    error: bool,
}

/// What a request ended with, for whoever made it.
#[derive(Clone, Debug)]
pub struct Outcome {
    response: String,
    is_error: bool,
}

impl Outcome {
    fn error(message: &str) -> Self {
        Self {
            response: message.to_string(),
            is_error: true,
        }
    }
}

#[derive(Deserialize, Debug)]
pub struct PollQuery {
    plugin: Option<u32>,
}

pub struct AppState {
    process_queue: VecDeque<ToolArguments>,
    output_map: HashMap<Uuid, mpsc::UnboundedSender<Outcome>>,
    waiter: watch::Receiver<()>,
    trigger: watch::Sender<()>,
    /// This instance does not talk to Studio: another one holds the port, and requests are sent to it.
    is_relay: bool,
    /// When a plugin too old for this server last asked for requests.
    old_plugin_seen: Option<Instant>,
    /// Becomes true when this instance is closing: its MCP client is gone.
    closing: watch::Sender<bool>,
}
pub type PackedState = Arc<Mutex<AppState>>;

impl AppState {
    pub fn new() -> Self {
        let (trigger, waiter) = watch::channel(());
        let (closing, _) = watch::channel(false);
        Self {
            process_queue: VecDeque::new(),
            output_map: HashMap::new(),
            waiter,
            trigger,
            is_relay: false,
            old_plugin_seen: None,
            closing,
        }
    }

    /// Tells everything that waits in this instance that it is closing.
    pub fn close(&self) {
        self.closing.send_replace(true);
    }

    /// Changes to true when this instance closes.
    pub fn closing(&self) -> watch::Receiver<bool> {
        self.closing.subscribe()
    }

    pub fn set_relay(&mut self, is_relay: bool) {
        self.is_relay = is_relay;
    }

    pub fn is_relay(&self) -> bool {
        self.is_relay
    }

    /// Takes a request out of the queue. False when it is not there anymore: somebody took it.
    fn withdraw(&mut self, id: Uuid) -> bool {
        let before = self.process_queue.len();
        self.process_queue.retain(|queued| queued.id != Some(id));
        self.process_queue.len() != before
    }
}

impl Default for AppState {
    fn default() -> Self {
        Self::new()
    }
}

impl ToolArguments {
    fn new(args: ToolArgumentValues) -> (Self, Uuid) {
        Self { args, id: None }.with_id()
    }
    fn with_id(self) -> (Self, Uuid) {
        let id = Uuid::new_v4();
        (
            Self {
                args: self.args,
                id: Some(id),
            },
            id,
        )
    }
}

/// Leaves a request for Studio and waits for what it answers. A request that nobody takes is not
/// left in the queue: it would be done whenever Studio connected, long after it was asked for.
async fn dispatch(state: &PackedState, command: ToolArguments, id: Uuid) -> Outcome {
    let (tx, mut rx) = mpsc::unbounded_channel::<Outcome>();
    let (trigger, margin) = {
        let mut state = state.lock().await;
        state.process_queue.push_back(command);
        state.output_map.insert(id, tx);
        let margin = if state.is_relay {
            RELAY_MARGIN
        } else {
            Duration::ZERO
        };
        (state.trigger.clone(), margin)
    };
    let _ = trigger.send(());

    if let Ok(answer) = tokio::time::timeout(PICKUP_TIMEOUT + margin, rx.recv()).await {
        return answer.unwrap_or_else(|| Outcome::error(NO_ANSWER));
    }

    let (was_waiting, old_plugin) = {
        let mut state = state.lock().await;
        let was_waiting = state.withdraw(id);
        if was_waiting {
            state.output_map.remove(&id);
        }
        let old_plugin = state
            .old_plugin_seen
            .is_some_and(|seen| seen.elapsed() < OLD_PLUGIN_MEMORY);
        (was_waiting, old_plugin)
    };
    if was_waiting {
        return Outcome::error(if old_plugin {
            OLD_PLUGIN
        } else {
            NOT_CONNECTED
        });
    }

    match tokio::time::timeout(ANSWER_TIMEOUT, rx.recv()).await {
        Ok(Some(answer)) => answer,
        _ => {
            let mut state = state.lock().await;
            state.withdraw(id);
            state.output_map.remove(&id);
            Outcome::error(NO_ANSWER)
        }
    }
}

#[derive(Clone)]
pub struct RBXStudioServer {
    state: PackedState,
    tool_router: rmcp::handler::server::tool::ToolRouter<Self>,
}

#[tool_handler]
impl ServerHandler for RBXStudioServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo {
            protocol_version: ProtocolVersion::V_2025_03_26,
            capabilities: ServerCapabilities::builder().enable_tools().build(),
            server_info: Implementation {
                name: env!("CARGO_PKG_NAME").to_string(),
                version: env!("CARGO_PKG_VERSION").to_string(),
            },
            instructions: Some(INSTRUCTIONS.to_string()),
        }
    }
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct NoArguments {}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct OpenScene {
    #[schemars(
        description = "Name of the scene, or its id when several scenes have the same name"
    )]
    scene_name: String,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct CreateScene {
    #[schemars(description = "Name of the new scene")]
    scene_name: String,
    #[schemars(
        description = "Whether to open the scene once it is created, which closes and saves the one that is open. True when it is left out"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    open: Option<bool>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct GetTiles {
    #[schemars(description = "Only the tiles of this tilemap. Every tilemap when it is left out")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tilemap_name: Option<String>,
    #[schemars(
        description = "First column of the part of the scene to read. The whole scene when column and row are left out"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    column: Option<f64>,
    #[schemars(description = "First row of the part of the scene to read")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    row: Option<f64>,
    #[schemars(description = "Last column of the part to read, included")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_column: Option<f64>,
    #[schemars(description = "Last row of the part to read, included")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_row: Option<f64>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct Tile {
    #[schemars(
        description = "Name of the tile, as get_tilemaps gives it. A tile without a name is written \"@x,y\", as get_tiles gives it"
    )]
    tile_name: String,
    #[schemars(description = "Column of the cell. Columns grow to the right")]
    column: f64,
    #[schemars(description = "Row of the cell. Rows grow downwards")]
    row: f64,
    #[schemars(
        description = "To fill a rectangle with the tile: its last column, included. One cell when it is left out"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_column: Option<f64>,
    #[schemars(
        description = "To fill a rectangle with the tile: its last row, included. One cell when it is left out"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_row: Option<f64>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct Tilemap {
    #[schemars(description = "Name of the tilemap, as get_tilemaps gives it")]
    tilemap_name: String,
    #[schemars(description = "The tiles of this tilemap to place in the scene")]
    tiles: Vec<Tile>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct PlaceTiles {
    #[schemars(description = "What to place, by tilemap")]
    tilemaps: Vec<Tilemap>,
    #[schemars(
        description = "Whether to remove first the other tiles those cells have. When it is false or left out, the tile is put over what is there, as the tile editor does"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replace: Option<bool>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct TileArea {
    #[schemars(description = "Column of the cell, or first column of the rectangle")]
    column: f64,
    #[schemars(description = "Row of the cell, or first row of the rectangle")]
    row: f64,
    #[schemars(description = "Last column of the rectangle, included. One cell when it is left out")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_column: Option<f64>,
    #[schemars(description = "Last row of the rectangle, included. One cell when it is left out")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    to_row: Option<f64>,
    #[schemars(
        description = "Only this tile of the tilemap is removed. When it is left out, every tile in those cells is, whichever tilemap it is from"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tile_name: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct RemoveTiles {
    #[schemars(
        description = "The tilemap whose grid the columns and rows are counted on: tilemaps with another tile size have cells of another size"
    )]
    tilemap_name: String,
    #[schemars(description = "The cells or rectangles to clear")]
    areas: Vec<TileArea>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct ObjectNames {
    #[schemars(
        description = "Names of the objects, or their ids when several objects have the same name"
    )]
    objects: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct ObjectChanges {
    #[schemars(description = "Name of the object")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[schemars(description = "Horizontal position of its center, in pixels")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    x: Option<f64>,
    #[schemars(description = "Vertical position of its center, in pixels. It grows downwards")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    y: Option<f64>,
    #[schemars(description = "Width in pixels")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    width: Option<f64>,
    #[schemars(description = "Height in pixels")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    height: Option<f64>,
    #[schemars(
        description = "Properties of the object to set, by name, such as {\"Anchored\": true, \"Mass\": 20}. get_objects gives the ones an object has and how each value is written: numbers, texts and booleans as they are, a Vector2 as [x, y], a color as \"#rrggbb\" and an enum by the name of its item"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    properties: Option<Map<String, Value>>,
    #[schemars(
        description = "Properties of the Roblox instance of the object to set, by name, such as {\"Image\": \"rbxassetid://123\", \"ZIndex\": 2, \"Rotation\": 45, \"Visible\": false}. get_objects gives the ones that can be set. A UDim2 is written [x scale, x offset, y scale, y offset]"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    instance: Option<Map<String, Value>>,
    #[schemars(
        description = "The tags the object has to end with: the ones it has and are not here are removed"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tags: Option<Vec<String>>,
    #[schemars(
        description = "Name of the environment (a group of objects) to put the object in, or an empty text to take it out of the one it is in"
    )]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    environment: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct NewObject {
    #[schemars(
        description = "Class of the object: StaticObject, PhysicalObject, Sprite, Character, Light, Parallax, Fluid, Particle, Sound, Shader, ReactiveLabel, ProximityPrompt2D or Environment"
    )]
    class_name: String,
    #[serde(flatten)]
    changes: ObjectChanges,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct CreateObjects {
    #[schemars(description = "The objects to create")]
    objects: Vec<NewObject>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct ObjectUpdate {
    #[schemars(
        description = "Name of the object to change, or its id when several objects have the same name"
    )]
    object: String,
    #[serde(flatten)]
    changes: ObjectChanges,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
struct UpdateObjects {
    #[schemars(description = "The objects to change, each with only what changes")]
    objects: Vec<ObjectUpdate>,
}

#[derive(Debug, Deserialize, Serialize, schemars::JsonSchema, Clone)]
enum ToolArgumentValues {
    GetScenes(NoArguments),
    OpenScene(OpenScene),
    CreateScene(CreateScene),
    GetScene(NoArguments),
    GetTilemaps(NoArguments),
    GetTiles(GetTiles),
    PlaceTiles(PlaceTiles),
    RemoveTiles(RemoveTiles),
    GetObjects(ObjectNames),
    CreateObjects(CreateObjects),
    UpdateObjects(UpdateObjects),
    RemoveObjects(ObjectNames),
}

#[tool_router]
impl RBXStudioServer {
    pub fn new(state: PackedState) -> Self {
        Self {
            state,
            tool_router: Self::tool_router(),
        }
    }

    #[tool(
        description = "Lists the scenes of the place that is open in Roblox Studio, tells which one is open and whether the scenes can be changed now. Another person editing the same place can be holding them."
    )]
    async fn get_scenes(
        &self,
        _args: Parameters<NoArguments>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::GetScenes(NoArguments {}))
            .await
    }

    #[tool(
        description = "Opens a scene to read and edit it, and returns what get_scene returns. The scene that was open is saved and closed first: only one is open at a time."
    )]
    async fn open_scene(
        &self,
        Parameters(args): Parameters<OpenScene>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::OpenScene(args))
            .await
    }

    #[tool(
        description = "Creates an empty scene and opens it, unless open is false. The scene that was open is saved and closed first."
    )]
    async fn create_scene(
        &self,
        Parameters(args): Parameters<CreateScene>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::CreateScene(args))
            .await
    }

    #[tool(
        description = "Returns what the open scene has: its objects (id, name, class, and x, y, width and height in pixels) and, for each tilemap used in it, how many tiles there are of each kind and the columns and rows they span. Use get_tiles for where each tile is and get_objects for the properties of an object."
    )]
    async fn get_scene(
        &self,
        _args: Parameters<NoArguments>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::GetScene(NoArguments {}))
            .await
    }

    #[tool(
        description = "Returns the tilemaps the user has set up in the plugin: the name of each, its tile_size (the side of a cell of its grid, in pixels of the scene) and its tiles with their names, whether they collide and their z_index. Only tiles the user gave a name to can be placed by name."
    )]
    async fn get_tilemaps(
        &self,
        _args: Parameters<NoArguments>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::GetTilemaps(NoArguments {}))
            .await
    }

    #[tool(
        description = "Returns where the tiles of the open scene are, by tilemap and by tile. Each area is [column, row] for one cell, or [column, row, to_column, to_row] for a rectangle filled with that tile, both ends included. A scene can be read in parts with column, row, to_column and to_row."
    )]
    async fn get_tiles(
        &self,
        Parameters(args): Parameters<GetTiles>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::GetTiles(args))
            .await
    }

    #[tool(
        description = "Places tiles in the open scene, on the grid of their tilemap: the cell (column, row) is one tile, and with to_column and to_row a whole rectangle is filled with the same tile. A cell that already has that same tile is left as it is. Nothing is placed if a tilemap or a tile does not exist. Up to 4000 tiles in one request."
    )]
    async fn place_tiles(
        &self,
        Parameters(args): Parameters<PlaceTiles>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::PlaceTiles(args))
            .await
    }

    #[tool(
        description = "Removes tiles from cells or rectangles of the open scene, counted on the grid of a tilemap. Every tile in them is removed, or only one kind of tile when tile_name is given."
    )]
    async fn remove_tiles(
        &self,
        Parameters(args): Parameters<RemoveTiles>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::RemoveTiles(args))
            .await
    }

    #[tool(
        description = "Returns everything about some objects of the open scene: their properties, their tags and the properties of their Roblox instance (image, size, position, rotation, z index...), written the way create_objects and update_objects take them."
    )]
    async fn get_objects(
        &self,
        Parameters(args): Parameters<ObjectNames>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::GetObjects(args))
            .await
    }

    #[tool(
        description = "Creates objects in the open scene. Without x and y an object appears in the middle of what the user is looking at, and without an image it shows the icon of its class. An Environment is a group: objects created after it in the same request can be put in it by its name. Nothing is created if something that was asked cannot be done."
    )]
    async fn create_objects(
        &self,
        Parameters(args): Parameters<CreateObjects>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::CreateObjects(args))
            .await
    }

    #[tool(
        description = "Changes objects of the open scene: name, position, size, properties, properties of their instance, tags or the environment they are in. Only what is given changes. Nothing is changed if something that was asked cannot be done."
    )]
    async fn update_objects(
        &self,
        Parameters(args): Parameters<UpdateObjects>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::UpdateObjects(args))
            .await
    }

    #[tool(
        description = "Removes objects from the open scene. Removing an environment removes the objects it holds too. Tiles are removed with remove_tiles."
    )]
    async fn remove_objects(
        &self,
        Parameters(args): Parameters<ObjectNames>,
    ) -> Result<CallToolResult, ErrorData> {
        self.generic_tool_run(ToolArgumentValues::RemoveObjects(args))
            .await
    }

    async fn generic_tool_run(
        &self,
        args: ToolArgumentValues,
    ) -> Result<CallToolResult, ErrorData> {
        let (command, id) = ToolArguments::new(args);
        tracing::debug!("Running command: {:?}", command);
        let outcome = dispatch(&self.state, command, id).await;
        tracing::debug!("Sending to MCP: {outcome:?}");
        let content = vec![Content::text(outcome.response)];
        if outcome.is_error {
            Ok(CallToolResult::error(content))
        } else {
            Ok(CallToolResult::success(content))
        }
    }
}

pub async fn request_handler(
    State(state): State<PackedState>,
    Query(poll): Query<PollQuery>,
) -> Result<impl IntoResponse> {
    // The plugin is not left waiting on an instance that is closing: it would not ask the one
    // that takes its place until this wait ended, and the requests made meanwhile would fail
    let mut closing = state.lock().await.closing();

    if poll.plugin.unwrap_or(1) < PLUGIN_PROTOCOL {
        // A plugin from before the requests of this server. It is given none, and the requests
        // stay for a plugin that knows them; it is only remembered that it asked
        state.lock().await.old_plugin_seen = Some(Instant::now());
        tokio::select! {
            _ = tokio::time::sleep(LONG_POLL_DURATION) => {}
            _ = closing.wait_for(|is_closing| *is_closing) => {}
        }
        return Ok((StatusCode::LOCKED, String::new()).into_response());
    }

    let wait = tokio::time::timeout(LONG_POLL_DURATION, async {
        loop {
            let mut waiter = {
                let mut state = state.lock().await;
                if let Some(task) = state.process_queue.pop_front() {
                    return Ok::<ToolArguments, Error>(task);
                }
                // What was sent until now is taken as seen. Without this, every copy of the
                // receiver saw the first request ever as new and this loop never waited
                state.waiter.borrow_and_update();
                state.waiter.clone()
            };
            waiter.changed().await?
        }
    });
    let taken = tokio::select! {
        taken = wait => taken,
        _ = closing.wait_for(|is_closing| *is_closing) => {
            return Ok((StatusCode::LOCKED, String::new()).into_response());
        }
    };
    match taken {
        Ok(result) => Ok(Json(result?).into_response()),
        _ => Ok((StatusCode::LOCKED, String::new()).into_response()),
    }
}

pub async fn response_handler(
    State(state): State<PackedState>,
    Json(payload): Json<RunCommandResponse>,
) -> Result<impl IntoResponse> {
    tracing::debug!("Received reply from studio {payload:?}");
    let mut state = state.lock().await;
    let tx = state
        .output_map
        .remove(&payload.id)
        .ok_or_eyre("Unknown ID")?;
    // Whoever asked may have stopped waiting: there is nothing to do about it here
    let _ = tx.send(Outcome {
        response: payload.response,
        is_error: payload.error,
    });
    Ok(())
}

pub async fn proxy_handler(
    State(state): State<PackedState>,
    Json(command): Json<ToolArguments>,
) -> Result<impl IntoResponse> {
    let id = command.id.ok_or_eyre("Got proxy command with no id")?;
    tracing::debug!("Received request to proxy {command:?}");
    let outcome = dispatch(&state, command, id).await;
    tracing::debug!("Sending back to dud: {outcome:?}");
    Ok(Json(RunCommandResponse {
        response: outcome.response,
        id,
        error: outcome.is_error,
    }))
}

/// Why the relay stopped.
pub enum RelayEnd {
    /// This instance is closing.
    Closed,
    /// The instance that held the port may be gone: this one can try to take its place.
    PortMayBeFree,
}

/// How often an instance that relays looks whether the port is free. The one that held it is gone
/// when its MCP client is closed, and Studio is left with nobody to ask until another takes it.
const PORT_CHECK_INTERVAL: Duration = Duration::from_secs(3);

/// Sends the requests of this instance to the one that holds the port and talks to Studio.
pub async fn dud_proxy_loop(state: PackedState, mut exit: watch::Receiver<bool>) -> RelayEnd {
    let client = reqwest::Client::new();

    let mut waiter = { state.lock().await.waiter.clone() };
    loop {
        if *exit.borrow() {
            return RelayEnd::Closed;
        }

        let entry = { state.lock().await.process_queue.pop_front() };
        let Some(entry) = entry else {
            tokio::select! {
                changed = waiter.changed() => {
                    if changed.is_err() {
                        return RelayEnd::Closed;
                    }
                }
                _ = exit.changed() => return RelayEnd::Closed,
                _ = tokio::time::sleep(PORT_CHECK_INTERVAL) => return RelayEnd::PortMayBeFree,
            }
            continue;
        };

        let Some(id) = entry.id else {
            continue;
        };

        let res = client
            .post(format!("http://127.0.0.1:{STUDIO_PLUGIN_PORT}/proxy"))
            .timeout(PICKUP_TIMEOUT + ANSWER_TIMEOUT + RELAY_MARGIN)
            .json(&entry)
            .send()
            .await;

        let outcome = match res {
            Ok(res) if res.status().is_success() => match res.json::<RunCommandResponse>().await {
                Ok(reply) => Outcome {
                    response: reply.response,
                    is_error: reply.error,
                },
                Err(error) => {
                    tracing::error!("Failed to read what was proxied: {error:?}");
                    Outcome::error(NO_ANSWER)
                }
            },
            Ok(res) => {
                tracing::error!("Failed to proxy: {:?}", res.status());
                Outcome::error(NO_ANSWER)
            }
            Err(error) if error.is_connect() => {
                // Nobody is listening: the other instance is gone, and the request never left.
                // It goes back to the queue, for Studio to take it from this instance or to be
                // sent to whichever instance holds the port now
                tracing::info!("The instance that held the port is gone: {error:?}");
                {
                    let mut state = state.lock().await;
                    if state.output_map.contains_key(&id) {
                        state.process_queue.push_front(entry);
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
                return RelayEnd::PortMayBeFree;
            }
            Err(error) => {
                tracing::error!("Failed to proxy: {error:?}");
                Outcome::error(NO_ANSWER)
            }
        };

        let tx = { state.lock().await.output_map.remove(&id) };
        if let Some(tx) = tx {
            let _ = tx.send(outcome);
        }
    }
}
