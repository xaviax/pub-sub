import type {ConfirmChannel} from "amqplib";

export function publishJSON<T>(
  ch: ConfirmChannel,
  exchange: string,
  routingKey: string,
  value: T,
): Promise<void> {

    const serializedValue = Buffer.from(JSON.stringify(value))

    return new Promise((resolve, reject) => {

            ch.publish(exchange,routingKey,serializedValue,{contentType:"application/json"},(err, ok) => {
        if (err)
        {
            reject(err)
        } else {
            resolve()
        }
    })


    })




    
}