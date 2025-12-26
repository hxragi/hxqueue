use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

const MAX_SIZE: usize = 255;

#[derive(Clone)]
struct Message {
    id: u64,
    content: String,
}

struct Task {
    queue_name: String,
    message: Message,
}

struct QueueInner {
    messages: VecDeque<Task>,
}

struct Queue {
    inner: Mutex<QueueInner>,
    condvar: Condvar,
}

impl Queue {
    fn new() -> Self {
        Queue {
            inner: Mutex::new(QueueInner {
                messages: VecDeque::new(),
            }),
            condvar: Condvar::new(),
        }
    }

    fn push(&self, task: Task) {
        let mut guard = self.inner.lock().unwrap();
        while guard.messages.len() >= MAX_SIZE {
            guard = self.condvar.wait(guard).unwrap();
        }
        guard.messages.push_back(task);
        self.condvar.notify_one();
    }

    fn pop(&self) -> Task {
        let mut guard = self.inner.lock().unwrap();
        while guard.messages.is_empty() {
            guard = self.condvar.wait(guard).unwrap();
        }
        guard.messages.pop_front().unwrap()
    }
}

fn producer(queues: Arc<HashMap<String, Arc<Queue>>>) {
    let mut counter = 1u64;

    loop {
        for (queue_name, queue) in queues.iter() {
            let task = Task {
                queue_name: queue_name.clone(),
                message: Message {
                    id: counter,
                    content: format!("Message {} for {}", counter, queue_name),
                },
            };
            queue.push(task);
            counter += 1;
        }

        thread::sleep(Duration::from_millis(500));
    }
}

fn consumer(queue: Arc<Queue>, processed: Arc<Mutex<Vec<u64>>>) {
    loop {
        let task = queue.pop();
        process(task, &processed);
    }
}

fn process(task: Task, processed: &Arc<Mutex<Vec<u64>>>) {
    println!(
        "[{}] Processing task {}: {}",
        task.queue_name, task.message.id, task.message.content
    );
    processed.lock().unwrap().push(task.message.id);
    thread::sleep(Duration::from_millis(100));
}

fn main() {
    let mut map = HashMap::new();
    map.insert("telegram".to_string(), Arc::new(Queue::new()));
    map.insert("discord".to_string(), Arc::new(Queue::new()));
    let queues = Arc::new(map);

    let processed = Arc::new(Mutex::new(Vec::new()));

    let queues_clone = Arc::clone(&queues);
    thread::spawn(move || {
        producer(queues_clone);
    });

    let telegram_queue = Arc::clone(queues.get("telegram").unwrap());
    let discord_queue = Arc::clone(queues.get("discord").unwrap());

    let processed_clone1 = Arc::clone(&processed);
    let processed_clone2 = Arc::clone(&processed);

    thread::spawn(move || {
        consumer(telegram_queue, processed_clone1);
    });

    thread::spawn(move || {
        consumer(discord_queue, processed_clone2);
    });

    loop {
        thread::sleep(Duration::from_secs(5));
        let len = processed.lock().unwrap().len();
        println!("Total processed tasks so far: {}", len);
    }
}
