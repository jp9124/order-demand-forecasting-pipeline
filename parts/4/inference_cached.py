import sys
import redis

REDIS_HOST = "redis"
REDIS_PORT = 6379

def main():
    if len(sys.argv) != 4:
        print("Usage: python3 inference_cached.py <day_of_week> <hour_of_day> <category>")
        sys.exit(1)

    day = int(sys.argv[1])
    hour = int(sys.argv[2])
    category = sys.argv[3]

    key = f"{day}:{hour}:{category}"

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    value = r.get(key)

    if value is None:
        print("No cached prediction found.")
    else:
        print(f"Cached prediction: {value}")

if __name__ == "__main__":
    main()
