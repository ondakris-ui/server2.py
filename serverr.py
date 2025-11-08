import json
import os # Nieuwe import voor dynamische poort
from starlette.applications import Starlette
from starlette.routing import WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
import uvicorn
import collections

# Globale status opslag
# clients: { nickname: WebSocket }
clients = {} 
# public_keys: { nickname: key_pem_string }
public_keys = {}

async def broadcast(message: dict):
    """Verstuurt een JSON-bericht naar alle actieve clients."""
    # Gebruik een list() copy om RuntimeError: dictionary changed size during iteration te voorkomen
    disconnected_clients = []
    
    # Maak de JSON-string één keer aan
    json_message = json.dumps(message)
    
    for nickname, ws in list(clients.items()):
        try:
            # We versturen altijd een JSON string
            await ws.send_text(json_message)
        except RuntimeError:
            # Kan gebeuren als client net is gesloten
            disconnected_clients.append(nickname)
        except Exception as e:
            print(f"Fout bij het versturen van broadcast naar {nickname}: {e}")
            disconnected_clients.append(nickname)
            
    # Opschonen van verbroken clients
    for nickname in disconnected_clients:
        if nickname in clients:
            del clients[nickname]
            print(f"[SYSTEM] Client {nickname} verwijderd na broadcast fout.")
            await send_disconnect_to_peers(nickname) # Informeer anderen dat deze client weg is
            
async def send_to_peer(nickname: str, message: dict):
    """Verstuurt een JSON-bericht naar een specifieke client."""
    if nickname in clients:
        try:
            await clients[nickname].send_text(json.dumps(message))
            return True
        except Exception as e:
            print(f"Fout bij versturen naar {nickname}: {e}")
            return False
    return False

async def send_disconnect_to_peers(nickname):
    """Informeert alle peers dat een client is verbroken."""
    message = {
        'type': 'PEER_DISCONNECT',
        'sender': nickname,
        'content': f"Gebruiker {nickname} heeft de chat verlaten."
    }
    await broadcast(message)
    
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    nickname = None
    
    try:
        # 1. ONTVANGEN NICKNAME (Eerste bericht)
        nickname_msg = await websocket.receive_text()
        nickname = nickname_msg.strip()
        
        if nickname in clients:
            # Nickname is al in gebruik, verbreek de verbinding
            await websocket.send_text(json.dumps({"type": "INFO", "content": f"Nickname '{nickname}' is al in gebruik. Verbreek de verbinding."}))
            return
        
        clients[nickname] = websocket
        
        # Stuur de nieuwe client een welkomstbericht
        await websocket.send_text(json.dumps({"type": "INFO", "content": f"Welkom, {nickname}. Wacht op sleuteluitwisseling..."}))
        
        # 2. ONTVANGEN PUBLIEKE SLEUTEL
        key_payload_str = await websocket.receive_text()
        key_payload = json.loads(key_payload_str)
        
        if key_payload.get('type') == 'KEY' and key_payload.get('key'):
            key_pem = key_payload['key']
            public_keys[nickname] = key_pem
            print(f"[SYSTEM] Publieke sleutel ontvangen en opgeslagen voor {nickname}.")

            # STAP A: VERSTUUR ALLE BESTAANDE SLEUTELS NAAR DE NIEUWE CLIENT
            keys_to_send = {n: k for n, k in public_keys.items() if n != nickname}
            
            all_keys_message = {
                'type': 'ALL_KEYS',
                'keys': keys_to_send,
                'sender': 'SERVER'
            }
            await send_to_peer(nickname, all_keys_message)
            print(f"[SYSTEM] Alle {len(keys_to_send)} sleutels teruggestuurd naar {nickname}.")
            
            # STAP B: VERSTUUR DE NIEUWE SLEUTEL NAAR ALLE BESTAANDE CLIENTS
            new_key_message = {
                'type': 'KEY',
                'key': key_pem,
                'nickname': nickname,
                'sender': 'SERVER'
            }
            # Broadcast naar iedereen behalve de zender (zichzelf)
            for client_nick, ws in list(clients.items()):
                if client_nick != nickname:
                    await send_to_peer(client_nick, new_key_message)
                    
            await broadcast({"type": "INFO", "content": f"Gebruiker {nickname} is lid geworden van de E2EE-chat."})
        
        # 3. ONTVANGST LUS
        async for text in websocket.iter_text():
            try:
                message = json.loads(text)
                
                if message.get('type') == 'MESSAGE':
                    sender = message.get('sender', 'Onbekend')
                    target = message.get('target', 'BROADCAST')
                    content = message.get('content', 'Geen inhoud')

                    # De server voert geen decryptie/encryptie uit, alleen routering.
                    
                    if target != 'BROADCAST':
                        # GERICHTE BERICHTEN (E2EE-berichten gaan naar een target)
                        if target in clients:
                            # Stuur het bericht naar de ontvanger
                            success = await send_to_peer(target, message)
                            # Stuur het bericht terug naar de zender als bevestiging
                            await send_to_peer(sender, message) 
                            
                        else:
                            # Stuur een foutmelding terug naar de zender
                            error_msg = {"type": "INFO", "content": f"FOUT: Ontvanger {target} niet gevonden."}
                            await send_to_peer(sender, error_msg)

                    else:
                        # BROADCAST (alleen gebruikt als E2EE uit staat)
                        await broadcast(message)
                
                # Vraag om alle sleutels
                elif message.get('type') == 'GET_KEYS':
                    keys_to_send = {n: k for n, k in public_keys.items() if n != nickname}
                    all_keys_message = {
                        'type': 'ALL_KEYS',
                        'keys': keys_to_send,
                        'sender': 'SERVER'
                    }
                    await send_to_peer(nickname, all_keys_message)

                elif message.get('type') == 'DISCONNECT':
                    print(f"[SYSTEM] Client {nickname} heeft schoon afgesloten.")
                    break 
                    
            except json.JSONDecodeError:
                print(f"[ERROR] JSON Decode fout van {nickname}: {text}")
                
    except WebSocketDisconnect:
        print(f"[SYSTEM] Client {nickname} verbroken (WebSocketDisconnect).")
    except Exception as e:
        print(f"[ERROR] Onverwachte fout in endpoint voor {nickname}: {e}")
    finally:
        # Opschonen en afsluiten
        if nickname in clients:
            del clients[nickname]
        if nickname in public_keys:
            del public_keys[nickname]
            
        print(f"[SYSTEM] {nickname} verwijderd. Nog {len(clients)} actieve clients.")
        
        # Informeer alle overgebleven clients over de verbreking
        if nickname:
            await send_disconnect_to_peers(nickname)

# CORS Middleware toevoegen (alle origins toegestaan)
middleware = [
    Middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]),
]

# Starlette Applicatie
routes = [
    WebSocketRoute("/ws", websocket_endpoint),
]

app = Starlette(routes=routes, middleware=middleware)

if __name__ == "__main__":
    # Gebruik de PORT omgevingsvariabele van Render (standaard 8000)
    PORT = int(os.environ.get("PORT", 8000)) 
    print(f"--- E2EE CHAT SERVER GESTART op poort {PORT} ---")
    # Luister op 0.0.0.0 zodat Render de server extern kan benaderen
    uvicorn.run(app, host="0.0.0.0", port=PORT) 