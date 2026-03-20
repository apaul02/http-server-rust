use std::{
    collections::HashMap,
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::RwLock,
    usize,
};

use std::sync::{Arc, Mutex, mpsc};

type Job = Box<dyn FnOnce() + Send + 'static>;

enum Message {
    NewJob(Job),
    Terminate,
}

type Handler = fn() -> (&'static str, &'static str);

struct Router {
    routes: HashMap<String, Handler>,
}

impl Router {
    fn new() -> Router {
        Router {
            routes: HashMap::new(),
        }
    }

    fn add_route(&mut self, path: &str, handler: Handler) {
        self.routes.insert(path.to_string(), handler);
    }

    fn handle(&self, path: &str) -> (&'static str, &'static str) {
        if let Some(handle) = self.routes.get(path) {
            handle()
        } else {
            ("HTTP/1.1 404 NOT FOUND\r\n\r\n", "404.html")
        }
    }
}

struct Worker {
    id: usize,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Worker {
    pub fn new(id: usize, reciever: Arc<Mutex<mpsc::Receiver<Message>>>) -> Worker {
        let thread = std::thread::spawn(move || {
            loop {
                let job = reciever.lock().unwrap().recv().unwrap();
                println!("Worker got a job {} executing.", id);
                match job {
                    Message::NewJob(j) => j(),
                    Message::Terminate => break,
                };
            }
        });
        Worker {
            id,
            thread: Some(thread),
        }
    }
}

pub struct ThreadPool {
    workers: Vec<Worker>,
    sender: std::sync::mpsc::Sender<Message>,
}

impl ThreadPool {
    pub fn new(size: usize) -> ThreadPool {
        if size == 0 {
            panic!("Zero threads is useless");
        } else {
            let (sender, receiver) = mpsc::channel();
            let receiver = Arc::new(Mutex::new(receiver));
            let mut workers = Vec::with_capacity(size);
            for i in 0..size {
                let worker = Worker::new(i, Arc::clone(&receiver));
                workers.push(worker);
            }
            ThreadPool { workers, sender }
        }
    }

    pub fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let job = Box::new(f);
        self.sender.send(Message::NewJob(job)).unwrap();
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        println!("Sending terminate signal to all the workers");

        for _ in &self.workers {
            self.sender.send(Message::Terminate).unwrap();
        }

        println!("Sutting down all the workers");

        for work in &mut self.workers {
            println!("Shutting down worker: {}", work.id);

            if let Some(thread) = work.thread.take() {
                thread.join().unwrap();
            }
        }
    }
}

fn handle_index() -> (&'static str, &'static str) {
    ("HTTP/1.1 200 OK\r\n\r\n", "index.html")
}

fn handle_sleep() -> (&'static str, &'static str) {
    std::thread::sleep(std::time::Duration::from_secs(5));
    ("HTTP/1.1 200 OK\r\n\r\n", "index.html")
}

fn main() {
    let listener = TcpListener::bind("127.0.0.1:7878").unwrap();

    let pool = ThreadPool::new(4);

    let cache = Arc::new(RwLock::new(HashMap::<String, String>::new()));

    let mut router = Router::new();
    router.add_route("GET / HTTP/1.1", handle_index);
    router.add_route("GET /sleep HTTP/1.1", handle_sleep);

    let router = Arc::new(router);

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let cache_clone = Arc::clone(&cache);
                let router_clone = Arc::clone(&router);
                pool.execute(move || {
                    let mut buf_reader = BufReader::new(&mut stream);
                    let mut request_line = String::new();
                    buf_reader.read_line(&mut request_line).unwrap();
                    let request_line = request_line.trim().to_string();
                    let mut content_length: usize = 0;
                    loop {
                        let mut line = String::new();
                        buf_reader.read_line(&mut line).unwrap();
                        let line = line.trim();

                        if line.is_empty() {
                            break;
                        }

                        if line.starts_with("Content-Length: ") {
                            let num_str = line.trim_start_matches("Content-Length: ");
                            content_length = num_str.parse::<usize>().unwrap();
                        }
                    }

                    if content_length > 0 {
                        let mut body = vec![0; content_length];
                        buf_reader.read_exact(&mut body).unwrap();
                        println!("Recieved Body: {}", String::from_utf8_lossy(&body));
                    }
                    let (status_line, filename) = router_clone.handle(&request_line);

                    let cached_content = {
                        let read_lock = cache_clone.read().unwrap();
                        if let Some(content) = read_lock.get(filename) {
                            Some(content.clone())
                        } else {
                            None
                        }
                    };

                    let contents = match cached_content {
                        Some(text) => {
                            println!("Cache HIT!");
                            text
                        }
                        None => {
                            println!("Cache miss Reading from {}", filename);
                            let text = fs::read_to_string(filename).unwrap();

                            let mut write_lock = cache_clone.write().unwrap();
                            write_lock.insert(filename.to_string(), text.clone());
                            text
                        }
                    };
                    let response = format!("{}{}", status_line, contents);
                    let _ = stream.write_all(response.as_bytes());
                    stream.flush().unwrap();
                });
            }
            Err(e) => {
                eprintln!("Error occurred: {:?}", e);
            }
        }
    }
}
