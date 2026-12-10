import amqp, {type ConfirmChannel} from "amqplib";
import {
  clientWelcome,
  commandStatus,
  getInput,
  getMaliciousLog,
  printClientHelp,
  printQuit
} from "../internal/gamelogic/gamelogic.js";
import {
  ArmyMovesPrefix,
  ExchangePerilDirect,
  ExchangePerilTopic, GameLogSlug,
  PauseKey,
  WarRecognitionsPrefix
} from "../internal/routing/routing.js";
import {SimpleQueueType, subscribeJSON} from "../internal/pubsub/consume.js";
import {GameState} from "../internal/gamelogic/gamestate.js";
import {commandSpawn} from "../internal/gamelogic/spawn.js";
import {commandMove} from "../internal/gamelogic/move.js";
import {handlerMove, handlerPause, handlerWar} from "./handlers.js"
import type {GameLog} from "../internal/gamelogic/logs.js";
import {publishMsgPack} from "../internal/pubsub/publish.js";

async function main() {
  console.log("Starting Peril client...");

    const rabbitConnectionString = 'amqp://guest:guest@localhost:5672/'

    const conn =  await amqp.connect(rabbitConnectionString)

    console.log("Connected to RabbitMQ");

    const username = await clientWelcome()

    const queueName = `pause.${username}`
    const queueMove = `${ArmyMovesPrefix}.${username}`
    const queueWar = `${WarRecognitionsPrefix}`
  // we no longer need to declare and bind here now
   // const result = await declareAndBind(conn,ExchangePerilDirect,queueName,PauseKey,SimpleQueueType.Transient)

    //console.log("Printing Result.....\n", result)

    const channel = await  conn.createConfirmChannel()


    const game = new GameState(username)


  // this handles subscription with peril_direct for pauses
    await subscribeJSON(conn,ExchangePerilDirect,queueName,PauseKey,SimpleQueueType.Transient, handlerPause(game))

    //this handles subscription with peril_topic
    await subscribeJSON(conn,ExchangePerilTopic,queueMove,`${ArmyMovesPrefix}.*`,SimpleQueueType.Transient,handlerMove(game,channel))

    await subscribeJSON(conn,ExchangePerilTopic, queueWar,`${WarRecognitionsPrefix}.*`,SimpleQueueType.Durable, handlerWar(game,channel))


    while(true)
    {
      const userInput = await getInput()
      if(userInput.length === 0)
      {
        continue
      }

      else if(userInput[0] === "spawn")
      {

        try {
          commandSpawn(game,userInput)
        }
        catch (err) {
          console.log("Unable to spawn...",err)
        }

      }

      else if(userInput[0] === "move")
      {
        try {
          const moveData = commandMove(game,userInput)
          channel.publish(ExchangePerilTopic,queueMove,Buffer.from(JSON.stringify(moveData)),{contentType:"application/json"})
          console.log("Moved Successfully...")


        }
        catch (err) {
          console.log("Unable to move...",err)
        }
      }

      else if(userInput[0] === "status")
      {
        try {
          await commandStatus(game)
        }
        catch (err) {
          console.log("Unable to get status...",err)
        }
      }

      else if(userInput[0] === "help")
      {
        printClientHelp()
      }

      else if(userInput[0] === "spam")
      {
        let spamAmount :string | undefined | number = userInput[1]

        if (spamAmount === undefined)
        {
          console.log("Please enter a number of moves to spam")
          continue
        }

        spamAmount = parseInt(spamAmount)

        for (let i = 0; i < spamAmount; i++)
        {
          let log = getMaliciousLog()
          await publishMsgPack(channel,`${ExchangePerilTopic}`, `${GameLogSlug}.${game.getUsername()}`,log)
        }

        console.log("Spamming... not allowed")
      }

      else if (userInput[0] === "quit")
      {
        printQuit()
        process.exit(0)
      }

      else {
        console.log("Unknown command, please try again.")
      }

    }



}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});


export async function publishGameLog(channel:ConfirmChannel, username:string, message:string)
{
  const gameLog:GameLog = {
    username:username,
    message:message,
    currentTime:new Date(),
  }

  await publishMsgPack(channel,ExchangePerilTopic,`${GameLogSlug}.${username}`,gameLog)


}