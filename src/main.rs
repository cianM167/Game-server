use axum::Router;
use axum::extract::ws::{CloseCode, CloseFrame, Message, WebSocket, close_code};
use axum::extract::{Query, State, WebSocketUpgrade};
use axum::response::IntoResponse;
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::sync::watch;
use std::net::{Ipv4Addr, SocketAddr};
use std::{collections::HashMap, sync::{Arc, Mutex}, time::{Duration, Instant}};
use dashmap::DashMap;
use actix_cors::Cors;
use tokio::{time::sleep, sync::mpsc};
use uuid::Uuid;
use futures_util::{SinkExt, StreamExt, select};

use crate::models::{ClientMessage, ServerMessage};

mod models;
mod handlers;


pub type GameId = Uuid;
pub type PlayerId = Uuid;

#[derive(Debug, Serialize, Deserialize, Clone)]
enum CharacterState {
    Alive,
    Dying,
    Dead,
    Unconscious,
    Poisoned,
}

//structs and enums for for doing websockets
pub enum GameCommand {//internal messages :)
    Join {
        player_id: Uuid,
        ws_tx: mpsc::UnboundedSender<models::ServerMessage>,
    },
    Input {
        player_id: Uuid,
        input: models::ClientMessage, 
    },
    MoveCharacter {
        character_name: String,
        delta_x: f64,
        delta_y: f64,
        delta_z: f64,
    },
    Leave {
        player_id: Uuid,
    },
    CheckTimeout,
}

#[derive(Clone, Debug)]
pub struct GameHandle {
    pub id: GameId,
    pub tx: mpsc::UnboundedSender<GameCommand>
}

struct GameSession {
    players: HashMap<PlayerId, mpsc::UnboundedSender<ServerMessage>>,
    game: Game,
}

#[derive(Clone)]
struct GameRegistry {
    inner: Arc<DashMap<GameId, GameHandle>>,
}

impl GameRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(DashMap::new())
        }
    }

    pub fn get(&self, id: &GameId) -> Option<GameHandle> {
        self.inner.get(id).map(|e| e.clone())
    }

    pub fn insert(&self, id: GameId, handle: GameHandle) {
        self.inner.insert(id, handle);
    }

    pub fn remove_entry(&self, id: GameId) {
        self.inner.remove(&id);
    }
}

//structs for gamestateArc::new(DashMap::new());
#[derive(Debug, Serialize, Deserialize, Clone)]
struct Character {
    state: CharacterState,//rust enums my beloved <3

    str: i8,
    dex: i8,
    con: i8,
    int: i8,
    wiz: i8,
    chr: i8,
    
    hp: i8,
    ac: i8,

    initiative: i8,
    xposition: f64,
    yposition: f64,
    zposition: f64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Game {
    characters: HashMap<String, Character>,
}

#[axum::debug_handler]
async fn join_game(
    State(registry): State<GameRegistry>,
    Query(join): Query<models::JoinRequest>,
    ws: WebSocketUpgrade,
) -> impl IntoResponse {
    let game_id = join.game_id;
    //println!("Game id:{}", game_id);

    let game = match registry.get(&game_id) {
        Some(game) => game.clone(),
        None => spawn_game(game_id, registry.clone()),
    };

    //println!("Game handle is:{:?}", game);
    ws.on_upgrade(move |socket| handle_socket(socket, game))
}

async fn handle_socket(
    mut socket: WebSocket,
    game: GameHandle,
) {
    let player_id = Uuid::new_v4();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let inbound_sender = game.tx.clone();

    let _ = game.tx.send(GameCommand::Join { 
        player_id, 
        ws_tx: tx, 
    });

    let (mut sender, mut receiver) = socket.split();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

    let mut outbound_shutdown_rx = shutdown_rx.clone();
    let mut inbound_shutdown_rx = shutdown_rx;

    let outbound = tokio::spawn(async move {
        // while let Some(msg) = rx.recv().await {

        //     match msg {
        //         ServerMessage::Timeout => {
        //             let _ = sender.send(Message::Close(Some(CloseFrame {
        //                 code: close_code::NORMAL,
        //                 reason: "connection timed out".into(),
        //             }))).await;

        //             let _ = shutdown_tx.send(true);
        //             println!("Dropping sender");
        //             break;
        //         },

        //         _ => {
        //             let text = match serde_json::to_string(&msg) {
        //                 Ok(t) => t,
        //                 Err(_) => continue,
        //             };

        //             if sender.send(Message::Text(text.into())).await.is_err() {
        //                 let _ = shutdown_tx.send(true);
        //                 break;
        //             }
        //         },
        //     }

        // }

        loop {
            tokio::select! {
                msg = rx.recv() => {
                    match msg {
                        Some(ServerMessage::Timeout) => {
                            let _ = sender.send(Message::Close(Some(CloseFrame {
                                code: close_code::NORMAL,
                                reason: "connection timed out".into(),
                            }))).await;
                        },

                        _ => {
                            let text = match serde_json::to_string(&msg) {
                                Ok(t) => t,
                                Err(_) => continue,
                            };

                            if sender.send(Message::Text(text.into())).await.is_err() {
                                break;
                            }
                        }
                    }
                }

                _ = outbound_shutdown_rx.changed() => {
                    break;
                }
            }
        }

        println!("dropping sender");
    });

    let inbound = tokio::spawn(async move {
        loop {
            tokio::select! {
                msg = receiver.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            let _ = inbound_sender.send(GameCommand::MoveCharacter{ 
                                character_name: "Siegloof".into(),
                                delta_x: 10.,
                                delta_y: 10.,
                                delta_z: 0.,
                            });
                        },

                        Some(Ok(Message::Close(_))) => {
                            break;
                        },

                        Some(Ok(_)) => {}

                        Some(Err(e)) => {
                            break;
                        }

                        None => {
                            break;
                        }
                    }
                }

                _ = inbound_shutdown_rx.changed() => {
                    break;
                }
            }
        }

        println!("dropping receiver");
    });

    tokio::select! {
        _ = outbound => {},
        _ = inbound => {},
    }

    let _ = game.tx.send(GameCommand::Leave { player_id });
    shutdown_tx.send(true).ok();

    // outbound.abort();
    // inbound.abort();
}

async fn run_game_loop(
    game_id: Uuid,
    mut rx: UnboundedReceiver<GameCommand>,
    registry: GameRegistry,
) {
    let mut game_state = get_game(game_id);
    let mut players: HashMap< PlayerId, UnboundedSender<ServerMessage>> = HashMap::new();
    let mut last_updated = Instant::now();

    //wating for events

    while let Some(event) = rx.recv().await {
        match event {
            GameCommand::Join { player_id, ws_tx } => {
                last_updated = Instant::now();
                players.insert(player_id, ws_tx);
                //println!("Player {} joined game {}", player_id, game_id);
                println!("Players length:{}", players.len());

                // Send initial state
                if let Some(player) = players.get(&player_id) {
                    let _ = player.send(ServerMessage::Welcome { player_id });
                    let _ = player.send(ServerMessage::StateSnapshot(game_state.clone()));
                    println!("sending data to client");
                    //send data to joining player
                }
            },

            GameCommand::MoveCharacter { character_name, delta_x, delta_y, delta_z } => {
                let character = game_state.characters.get_mut(&character_name).unwrap();//handle this
                character.xposition += delta_x;
                character.yposition += delta_y;
                character.zposition += delta_z;
                println!("{:?}", character);

                for (_, player) in &players {
                    let _ = player.send(ServerMessage::UpdateEntity { entity: character.clone() });
                }
            }

            GameCommand::Input { player_id, input } => {
                last_updated = Instant::now();
                //apply update
            },

            GameCommand::Leave { player_id } => {
                last_updated = Instant::now();
                println!("Player left");
                
                players.remove(&player_id);

                if players.is_empty() {
                    break;
                }

            },

            GameCommand::CheckTimeout => {
                if Instant::now().duration_since(last_updated) >= Duration::from_mins(2) {
                    //Deconstruct self
                    for (_, player) in players {//let all the players know they have been timed out
                        let _ = player.send(ServerMessage::Timeout);
                    }

                    //move data to database
                    
                    break;
                }
            }
        }
    }

    println!("Killing inactive game");
    registry.remove_entry(game_id);//remove self from the registry
}

fn spawn_game(
    game_id: Uuid,
    registry: GameRegistry,
) -> GameHandle {
    let (tx, rx) = mpsc::unbounded_channel();

    let handle = GameHandle { 
        id:game_id,
        tx
    };

    registry.insert(game_id , handle.clone());

    tokio::spawn(run_game_loop(game_id, rx, registry.clone()));

    handle
}

fn get_game(game_id: Uuid) -> Game {
    let mut characters: HashMap<String, Character> = HashMap::new();
    characters.insert(//Temporary just to test functionality
        "Siegloof".into(),
        Character { 
            state: CharacterState::Alive, 
            str: 10, 
            dex: 10, 
            con: 10, 
            int: 10, 
            wiz: 10, 
            chr: 10, 
            hp: 10, 
            ac: 10, 
            initiative: 10, 
            xposition: 0., 
            yposition: 0., 
            zposition: 0., 
        }
        );
    
    Game { 
        characters: characters,
    }
}

fn connection_reaper(
    registry: GameRegistry,
) {
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(120)).await;//change to increase/decrease frequency of reaper sweeps

            //iterate through game registry
            //send timeout check message through game handle
            //if connection is closed drop the game from the registry
            for entry in registry.inner.iter() {
                let game = entry.value();
                let _ = game.tx.send(GameCommand::CheckTimeout);
            }
            println!("Length of registry: {}", registry.inner.len());
        }
    });
}

#[tokio::main]
async fn main() {
    let game_registry: GameRegistry = GameRegistry::new();

    connection_reaper(game_registry.clone());

    let app = Router::new()
        .route("/game/join", get(join_game))
        .with_state(game_registry);

    let addr = SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8080);
    axum_server::Server::bind(addr)
        .serve(app.into_make_service())
        .await
        .unwrap();
        
}
        

