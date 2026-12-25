use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::TcpStream,
};

pub async fn request_body(
    socket: &mut BufReader<TcpStream>,
    expected_request_line: Option<&str>,
) -> Value {
    let mut line = String::new();
    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
    if let Some(expected) = expected_request_line {
        assert_eq!(line, expected);
    }
    let mut length = None;
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = Some(value.trim().parse().unwrap());
        }
    }
    let mut body = vec![0; length.unwrap()];
    socket.read_exact(&mut body).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}
