import {type GameLog, writeLog} from "../internal/gamelogic/logs.js";

import {AckType} from "../internal/pubsub/consume.js";
import {printServerHelp} from "../internal/gamelogic/gamelogic.js";

export async function handlerLogs(gameLog: GameLog) {
    await writeLog(gameLog)
    printServerHelp()
    return AckType.Ack
}