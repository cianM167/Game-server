use serde::{Serialize, Deserialize};
use uuid::Uuid;

use crate::{Character, Game, GameId};

#[derive(Deserialize)]
pub struct JoinRequest {
    pub game_id: Uuid,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum ClientMessage {
    Join { game_id: GameId},
    Leave,
    Input ,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum ServerMessage {
    StateSnapshot(Game),
    Welcome { player_id: Uuid },
    UpdateEntity { entity: Character },
    Timeout,
    //StateDelta(GameDelta),
}

