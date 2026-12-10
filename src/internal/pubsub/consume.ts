import amqp, {type Channel} from "amqplib";
import {decode} from "@msgpack/msgpack";

export enum SimpleQueueType {
  Durable,
  Transient,
}

export enum AckType {
    Ack,
    NackRequeue,
    NackDiscard,
}

export async function declareAndBind(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType,
): Promise<[Channel, amqp.Replies.AssertQueue]>
{
    const channel = await conn.createChannel()

    const queue = await channel.assertQueue(queueName, {durable: queueType === SimpleQueueType.Durable, autoDelete:queueType === SimpleQueueType.Transient, exclusive: queueType === SimpleQueueType.Transient, arguments:{'x-dead-letter-exchange':'peril_dlx'}})

    await channel.bindQueue(queue.queue, exchange, key)

    return [channel, queue]
}


export async function subscribeJSON<T>(
    conn:amqp.ChannelModel,
    exchange:string,
    queueName: string,
    key:string,
    queueType: SimpleQueueType,
    handler: (data :T) => Promise<AckType> | AckType

) : Promise<void>
{
    const [channel, queue] = await declareAndBind(conn,exchange,queueName,key,queueType)
    await channel.prefetch(10)
    await channel.consume(queue.queue,async (msg:amqp.ConsumeMessage | null) =>{
            console.log("received a message DEBUG")
            if(!msg)
            {
                return
            }

           const msgString = msg.content.toString()
           const parsedMsgData = JSON.parse(msgString)
           const acktype = await handler(parsedMsgData)

            if (acktype === AckType.Ack)
            {   console.log("Acking message...")
                channel.ack(msg)
            }

            else if (acktype === AckType.NackRequeue)
            {   console.log("Nacking message...")
                channel.nack(msg,false,true)
            }

            else if (acktype === AckType.NackDiscard)
            {   console.log("Nacking message...")
                channel.nack(msg,false,false)
            }



        })
}


export async function subscribeMsgPack<T>(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  routingKey: string,
  simpleQueueType: SimpleQueueType,
  handler: (data: T) => Promise<AckType> | AckType,
): Promise<void>
{

     const [channel, queue] = await declareAndBind(conn,exchange,queueName,routingKey,simpleQueueType)

    await channel.consume(queue.queue,async (msg:amqp.ConsumeMessage | null) =>{
            console.log("received a message DEBUG")
            if(!msg)
            {
                return
            }


           const parsedMsgData = decode(msg.content) as T
           const acktype = await handler(parsedMsgData)

            if (acktype === AckType.Ack)
            {   console.log("Acking message...")
                channel.ack(msg)
            }

            else if (acktype === AckType.NackRequeue)
            {   console.log("Nacking message...")
                channel.nack(msg,false,true)
            }

            else if (acktype === AckType.NackDiscard)
            {   console.log("Nacking message...")
                channel.nack(msg,false,false)
            }


        })




}















