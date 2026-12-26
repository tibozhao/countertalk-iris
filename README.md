# CounterTalk (IRIS 5 Hackathon)
Two-way Deaf-accessible front-desk kiosk. They sign. It speaks. You speak. It signs back.

Run: `python3 server.py` then open http://127.0.0.1:8765/
Live mode: set env `SIGNSPEAK_API_KEY` (s8k_... from client.sign-speak.com portal) before starting; key stays server-side. Without it, clearly-labeled mock mode drives the full judge loop via phrase library.
Prototype only — not for emergency use.
