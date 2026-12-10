import type {GameState, PlayingState} from "../internal/gamelogic/gamestate.js";
import {handlePause} from "../internal/gamelogic/pause.js";
import {handleMove, MoveOutcome} from "../internal/gamelogic/move.js";
import type {ArmyMove, RecognitionOfWar} from "../internal/gamelogic/gamedata.js";
import {AckType} from "../internal/pubsub/consume.js";
import type {ConfirmChannel} from "amqplib";
import {WarRecognitionsPrefix} from "../internal/routing/routing.js";
import {publishJSON} from "../internal/pubsub/publish.js";
import {handleWar, WarOutcome} from "../internal/gamelogic/war.js";
import {publishGameLog} from "./index.js";
import {channel} from "node:diagnostics_channel";
import {writeLog} from "../internal/gamelogic/logs.js";
export function handlerPause(gameState:GameState) :(playingState:PlayingState) => AckType{

     return (playingState: PlayingState) =>{
        handlePause(gameState,playingState)
         process.stdout.write("> ")
        return AckType.Ack



    }

}

export   function handlerMove(gameState:GameState, channel: ConfirmChannel) : (armyMove:ArmyMove) => Promise<AckType>
{
    return async (armyMove:ArmyMove) => {

        const moveOutcome = handleMove(gameState,armyMove)
        process.stdout.write("> ")
        if (moveOutcome === MoveOutcome.Safe)
        {
            return AckType.Ack
        }

        else if (moveOutcome === MoveOutcome.MakeWar)
        {
            const rw: RecognitionOfWar = {
                attacker: armyMove.player,
                defender: gameState.getPlayerSnap(),
            }

            try {
                await publishJSON(channel,"peril_topic",`${WarRecognitionsPrefix}.${gameState.getUsername()}`,rw)
                return AckType.Ack
            }

            catch  {
                return AckType.NackRequeue

            }

        }

        else {
            return AckType.NackDiscard
        }


    }
}

export function handlerWar(gameState:GameState, channel:ConfirmChannel):(rw:RecognitionOfWar) => Promise<AckType> {



    return async (rw:RecognitionOfWar) => {

        try{
                const outcome = handleWar(gameState,rw)

    if(outcome.result === WarOutcome.NotInvolved) {
        return AckType.NackRequeue
    }

    else if (outcome.result === WarOutcome.NoUnits)
    {
        return AckType.NackDiscard
    }

    else if (outcome.result === WarOutcome.OpponentWon)
    {
        const message = `${outcome.winner} won a war against ${outcome.loser}`

        try{
            await publishGameLog(channel,gameState.getUsername(),message)
            return AckType.Ack
        }
        catch {
            return AckType.NackRequeue
        }




    }

    else if (outcome.result === WarOutcome.YouWon)
    {
        const message = `${outcome.winner} won a war against ${outcome.loser}`
        try{
            await publishGameLog(channel,gameState.getUsername(),message)
            return AckType.Ack
        }
        catch {
            return AckType.NackRequeue
        }

    }

    else if (outcome.result === WarOutcome.Draw)
    {
        const message = `A war between ${outcome.attacker} and ${outcome.defender} resulted in a draw.`
        try{
            await publishGameLog(channel,gameState.getUsername(),message)
            return AckType.Ack
        }
        catch {
            return AckType.NackRequeue
        }
    }

    else {
        console.log("Unknown outcome, Error!")
        return AckType.NackDiscard
    }

        }

        finally {
            process.stdout.write("> ")
        }


    }




}

