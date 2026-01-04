use futures::StreamExt;
use rabbitmq_stream_client::{Environment, types::OffsetSpecification};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. เชื่อมต่อ (ระบุ Port 5552 ตามที่ตั้งใน Docker)
    let environment = Environment::builder()
        .host("127.0.0.1")
        .port(5552)
        .build()
        .await?;

    let stream_name = "order_stream";

    // 2. ตรวจสอบและสร้าง Stream หากยังไม่มี (ป้องกัน Error: StreamDoesNotExist)
    environment.stream_creator().create(stream_name).await.ok(); // ใช้ .ok() เพื่อข้ามถ้ามันมีอยู่แล้ว

    println!(" [*] ห้องครัว (Stream) กำลังรอออเดอร์จาก '{}'...", stream_name);

    // 3. สร้าง Consumer
    let mut consumer = environment
        .consumer()
        .offset(OffsetSpecification::Next)
        .build(stream_name)
        .await?;

    // 4. วนลูปรับออเดอร์
    while let Some(delivery) = consumer.next().await {
        let delivery = delivery?;
        if let Some(body) = delivery.message().data() {
            let msg = String::from_utf8_lossy(body);
            println!(" [x] รับออเดอร์: {}", msg);

            // จำลองว่ากำลังทำอาหาร
            println!("     ...กำลังปรุง...");
            tokio::time::sleep(Duration::from_secs(2)).await;
            println!(" [✓] เสร็จแล้ว!");
        }
    }

    Ok(())
}
