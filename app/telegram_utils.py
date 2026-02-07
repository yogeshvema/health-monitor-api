import os
import httpx

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")

async def send_telegram_alert(chat_id: str, message: str):
    if not BOT_TOKEN:
        print("Telegram token not set in environment variables")
        return

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"

    payload = {
        "chat_id": chat_id,
        "text": message
    }

    try:
        async with httpx.AsyncClient(timeout=5) as client:
            response = await client.post(url, json=payload)

        if response.status_code != 200:
            print("Telegram API error:", response.text)

    except Exception as e:
        print("Telegram alert failed:", e)
