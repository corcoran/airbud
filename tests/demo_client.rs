use airbud::airflow::auth::Auth;
use airbud::airflow::client::AirflowClient;
use airbud::airflow::v1::V1Client;
use url::Url;

#[tokio::test]
#[ignore = "needs the demo Airflow on 127.0.0.1:18080"]
async fn lists_demo_dags() {
    let client = V1Client::new(
        Url::parse("http://127.0.0.1:18080").unwrap(),
        Auth::Basic {
            username: "admin".into(),
            password: "admin".into(),
        },
    );
    let dags = client.list_dags().await.unwrap();
    assert!(
        dags.iter().any(|d| d.dag_id == "weather_hourly"),
        "{dags:?}"
    );
}
