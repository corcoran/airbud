use airflow_tui::airflow::auth::Auth;
use airflow_tui::airflow::client::AirflowClient;
use airflow_tui::airflow::v1::V1Client;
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
    assert_eq!(dags.len(), 16);
}
