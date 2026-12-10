import amqp from "amqplib";
import {ExchangePerilDirect, ExchangePerilTopic, GameLogSlug, PauseKey} from "../internal/routing/routing.js";
import {type PlayingState} from "../internal/gamelogic/gamestate.js";
import {publishJSON} from "../internal/pubsub/publish.js";
import {getInput, printServerHelp} from "../internal/gamelogic/gamelogic.js";
import {SimpleQueueType, subscribeMsgPack} from "../internal/pubsub/consume.js";
import {handlerLogs} from "./handlers.js"

import {writeLog} from "../internal/gamelogic/logs.js";

async function main() {
  console.log("Starting Peril server...");

  const rabbitConnectionString = 'amqp://guest:guest@localhost:5672/'

  const conn =  await amqp.connect(rabbitConnectionString)

  const channel = await  conn.createConfirmChannel()

  //const queuePeril = await channel.assertQueue(GameLogSlug,{durable:true})

  //await channel.bindQueue(queuePeril.queue,ExchangePerilTopic,`${GameLogSlug}.*`)
  await subscribeMsgPack(conn,`${ExchangePerilTopic}`,`${GameLogSlug}`,`${GameLogSlug}.*`,SimpleQueueType.Durable,handlerLogs)

  // Used to run the server from a non-interactive source, like the multiserver.sh file
if (!process.stdin.isTTY) {
  console.log("Non-interactive mode: skipping command input.");
  return;
}

  printServerHelp()

  while(true)
  {
    const words = await getInput()
    if(words.length === 0)
    {
      continue
    }

    const firstWord = words[0]

    if(firstWord === "pause")
    {
      console.log("Sending a pause message...")
      await publishJSON(channel,ExchangePerilDirect,PauseKey,{isPaused:true} as PlayingState)
    }

    else if (firstWord === "resume")
    {
      console.log("Sending a resume message...")
      await publishJSON(channel,ExchangePerilDirect,PauseKey,{isPaused:false} as PlayingState)
    }

    else if (firstWord === "quit")
    {
      console.log("Shutting down...")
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
