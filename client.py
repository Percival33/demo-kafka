# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "colorama",
#     "kafka-python",
#     "typer[all]",
# ]
# ///

import typer
import threading
import json
import sys
from datetime import datetime
from kafka import KafkaProducer, KafkaConsumer
from colorama import Fore, Style, init

app = typer.Typer()
init(autoreset=True)

BROKER = "localhost:9092"
TOPIC = "chat"
TOPIC_SUM = "chat-sum"
COLOR_MAP = {}

# Global state
producer = None
consumer = None
consumer_thread = None
username = None
stop_consumer = False


def get_color_for_username(name: str) -> str:
    """Get consistent color based on username hash."""
    if name in COLOR_MAP:
        return COLOR_MAP[name]

    import hashlib
    hash_val = int(hashlib.md5(name.encode()).hexdigest(), 16)
    colors = [
        Fore.CYAN,
        Fore.MAGENTA,
        Fore.YELLOW,
        Fore.GREEN,
        Fore.BLUE,
        Fore.RED,
        Fore.LIGHTCYAN_EX,
        Fore.LIGHTMAGENTA_EX,
    ]
    color = colors[hash_val % len(colors)]
    COLOR_MAP[name] = color
    return color


def consume_messages():
    """Background thread to consume messages."""
    global stop_consumer

    try:
        for message in consumer:
            if stop_consumer:
                break

            try:
                data = json.loads(message.value.decode('utf-8'))
                sender = data['username']
                text = data['message']
                timestamp = data['timestamp']

                color = get_color_for_username(sender)
                print(f"\n{color}{sender}\n{Fore.WHITE}{timestamp}: {text}{Style.RESET_ALL}")
                sys.stdout.write(f"{Fore.LIGHTBLACK_EX}> {Style.RESET_ALL}")
                sys.stdout.flush()
            except Exception as e:
                print(f"Error parsing message: {e}")
    except Exception as e:
        if not stop_consumer:
            print(f"Consumer error: {e}")


@app.command()
def join(client_name: str):
    """Join the chat."""
    global producer, consumer, consumer_thread, username, stop_consumer

    try:
        username = client_name
        stop_consumer = False

        # Create producer
        producer = KafkaProducer(
            bootstrap_servers=[BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8') if isinstance(v, dict) else v
        )

        # Create consumer - consume from latest
        consumer = KafkaConsumer(
            TOPIC_SUM,
            bootstrap_servers=[BROKER],
            auto_offset_reset='latest',
            group_id=None,
            enable_auto_commit=True
        )

        # Start consumer thread
        consumer_thread = threading.Thread(target=consume_messages, daemon=True)
        consumer_thread.start()

        print(f"{Fore.GREEN}Joined as {client_name}{Style.RESET_ALL}")
        print(f"{Fore.LIGHTBLACK_EX}Type messages to send, type 'leave' to exit{Style.RESET_ALL}\n")

        # Interactive loop - send messages like kafka-console-producer
        while True:
            try:
                sys.stdout.write(f"{Fore.LIGHTBLACK_EX}> {Style.RESET_ALL}")
                sys.stdout.flush()
                message = sys.stdin.readline().strip()

                if not message:
                    continue

                if message.lower() == "leave":
                    leave()
                    break

                timestamp = datetime.now().strftime("%H:%M:%S")
                payload = {
                    "username": username,
                    "message": message,
                    "timestamp": timestamp
                }
                producer.send(TOPIC, value=payload)
                producer.flush()

            except KeyboardInterrupt:
                leave()
                break

    except Exception as e:
        print(f"{Fore.RED}Error: {e}{Style.RESET_ALL}")


@app.command()
def leave():
    """Leave the chat."""
    global producer, consumer, stop_consumer, username

    stop_consumer = True

    if producer:
        producer.close()
        producer = None

    if consumer:
        consumer.close()
        consumer = None

    print(f"{Fore.GREEN}Left the chat{Style.RESET_ALL}")
    raise typer.Exit()


if __name__ == "__main__":
    app()