import requests

def send_telegram_message(bot_token, chat_id, text):
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    data = {"chat_id": chat_id, "text": text}
    response = requests.post(url, data=data)
    return response.json()

if __name__ == "__main__":
    BOT_TOKEN = "REDACTED_TELEGRAM_BOT_TOKEN"
    CHAT_ID = "REDACTED_TELEGRAM_CHAT_ID"
    MESSAGE = "Ciao dal tuo bot Telegram!"
    
    result = send_telegram_message(BOT_TOKEN, CHAT_ID, MESSAGE)
    print(result)