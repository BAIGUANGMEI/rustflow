::: code-group

```python [Python]
from rustflow import flow, task

@task(retries=2)
def total(orders):
    return sum(orders)

@flow
def daily_report():
    return total([42, 18, 60])

print(daily_report())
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
