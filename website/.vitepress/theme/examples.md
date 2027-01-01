::: code-group

```python [Python]
from rustflow import flow, task

@task
def subtotal(orders, price):
    return orders * price

@flow
def daily_revenue():
    web = subtotal.submit(72, 25)
    app = subtotal.submit(36, 30)
    store = subtotal.submit(12, 45)
    return web.result() + app.result() + store.result()

print(daily_revenue())  # 3420
```

```rust [Rust]
use rustflow_sdk_rust::*;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ClientConfig::new("http://127.0.0.1:4200");
    let client = RustflowClient::connect(config).await?;
    let flow = FlowOptions::new("reports", "daily_report");

    FlowRunner::run(&client, flow, |ctx| async move {
        ctx.run_task(TaskOptions::new("total"), |_| async {
            Ok::<_, String>([42, 18, 60].iter().sum::<i32>())
        }).await
    }).await?;
    Ok(())
}
```

```bash [CLI]
rustflow version
rustflow server start
```

```bash [Docker]
git clone https://github.com/BAIGUANGMEI/rustflow.git
cd rustflow
docker compose --profile app up -d --build
```

:::
