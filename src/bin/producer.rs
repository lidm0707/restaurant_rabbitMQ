use rabbitmq_stream_client::Environment;
use rabbitmq_stream_client::types::Message;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 1. เชื่อมต่อเข้าพอร์ต 5552
    let environment = Environment::builder()
        .host("127.0.0.1")
        .port(5552)
        .build()
        .await?;

    let stream_name = "order_stream";

    // 2. ตรวจสอบ/สร้าง Stream ก่อน (เพื่อให้ Producer รันก่อนได้โดยไม่พัง)
    environment.stream_creator().create(stream_name).await.ok(); // ถ้ามีอยู่แล้วจะข้ามไป

    // 3. สร้าง Producer
    let producer = environment.producer().build(stream_name).await?;

    let order_data = "โต๊ะ 5: ผัดไทยกุ้งสด";

    // 4. ส่งข้อความพร้อมยืนยัน (Confirm)
    producer
        .send_with_confirm(Message::builder().body(order_data).build())
        .await?;

    println!(" [x] ส่งออเดอร์ไปที่ครัวเรียบร้อย: {}", order_data);

    // ปิด Producer อย่างปลอดภัย
    producer.close().await?;

    Ok(())
}
