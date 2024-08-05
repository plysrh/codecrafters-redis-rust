#![allow(unused_imports)]
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

fn parse_and_respond(input: &str) -> String {
    let lines: Vec<&str> = input.split("\r\n").collect();

    if lines.len() < 3 {
        return "+PONG\r\n".to_string();
    }

    // Parse RESP array format: *2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n
    let mut i = 0;
    let mut commands = Vec::new();

    while i < lines.len() {
        if lines[i].starts_with('$') && i + 1 < lines.len() {
            commands.push(lines[i + 1]);
            i += 2;
        } else {
            i += 1;
        }
    }

    if commands.is_empty() {
        return "+PONG\r\n".to_string();
    }

    match commands[0].to_uppercase().as_str() {
        "PING" => "+PONG\r\n".to_string(),
        "ECHO" => {
            if commands.len() > 1 {
                let arg = commands[1];

                format!("${}\r\n{}\r\n", arg.len(), arg)
            } else {
                "+PONG\r\n".to_string()
            }
        }
        _ => "+PONG\r\n".to_string(),
    }
}

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment the code below to pass the first stage

    let listener = TcpListener::bind("127.0.0.1:6379").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                println!("accepted new connection");
                thread::spawn(move || {
                    let mut stream = stream;

                    loop {
                        let mut buffer = [0; 512];

                        match stream.read(&mut buffer) {
                            Ok(0) => break, // Connection closed
                            Ok(n) => {
                                let input = String::from_utf8_lossy(&buffer[..n]);
                                let response = parse_and_respond(&input);
                                stream.write_all(response.as_bytes()).unwrap();
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
