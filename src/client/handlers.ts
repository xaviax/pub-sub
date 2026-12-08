import type {GameState, PlayingState} from "../internal/gamelogic/gamestate.js";
import {handlePause} from "../internal/gamelogic/pause.js";
import {handleMove} from "../internal/gamelogic/move.js";
import type {ArmyMove} from "../internal/gamelogic/gamedata.js";

export function handlerPause(gameState:GameState) :(playingState:PlayingState) => (void) {

    return (playingState: PlayingState) =>{
        handlePause(gameState,playingState)

       process.stdout.write("> ")


    }

}

export function handlerMove(gameState:GameState) : (armyMove:ArmyMove) => (void)
{
    return (armyMove:ArmyMove) =>{

        handleMove(gameState,armyMove)
        process.stdout.write("> ")
    }
}