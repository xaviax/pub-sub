import amqp from "amqplib";
import {ExchangePerilDirect} from "../internal/routing/routing.js";
import {PauseKey} from "../internal/routing/routing.js";
import {GameState, type PlayingState} from "../internal/gamelogic/gamestate.js";
import {GameLogSlug} from "../internal/routing/routing.js";
import {publishJSON} from "../internal/pubsub/publish.js";
import {getInput, printServerHelp} from "../internal/gamelogic/gamelogic.js";
async function main() {
  console.log("Starting Peril server...");

  const rabbitConnectionString = 'amqp://guest:guest@localhost:5672/'

  const conn =  await amqp.connect(rabbitConnectionString)

  const channel = await  conn.createConfirmChannel()

  const queuePeril = await channel.assertQueue(GameLogSlug,{durable:true})
  await channel.bindQueue(queuePeril.queue,ExchangePerilDirect,`${GameLogSlug}.*`)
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




  console.log("Connected to RabbitMQ");

  process.on('SIGINT', () => {
    conn.close()
    console.log("Connection closed, shutting down...")
    process.exit(0)
  })
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});
