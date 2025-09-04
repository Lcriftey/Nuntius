import socket
import threading

# Dirección y puerto del servidor
HOST = "192.168.0.21"
PORT = 5000

# Estructuras globales (protegidas con lock)
clientes = {}            # conn -> username
client_addrs = {}        # conn -> addr
pause_events = {}        # conn -> threading.Event()  (si está set => handler público corre; si clear => pausado)
pending_invites = {}     # connReceiver -> {'event': Event(), 'answer': None, 'sender_conn': connSender}
lock = threading.Lock()


def iniciar_servidor():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind((HOST, PORT))
    server.listen()
    print(f"[SERVIDOR] Escuchando en {HOST}:{PORT}")

    while True:
        conn, addr = server.accept()
        # crear evento de ejecución para el handler público (por defecto "run")
        ev = threading.Event()
        ev.set()
        with lock:
            client_addrs[conn] = addr
            pause_events[conn] = ev
        # arrancar handler público
        thread = threading.Thread(target=manejar_cliente, args=(conn, addr), daemon=True)
        thread.start()


def broadcast(mensaje, conexion_remitente=None):
    with lock:
        conns = list(clientes.keys())
    for client in conns:
        if client != conexion_remitente:
            try:
                client.send(mensaje.encode("utf-8"))
            except:
                # limpieza simple si falla
                try:
                    client.close()
                except:
                    pass
                with lock:
                    clientes.pop(client, None)
                    pause_events.pop(client, None)
                    client_addrs.pop(client, None)


def manejar_cliente(conn, addr):
    """Handler público por conexión. Se puede pausar via pause_events[conn].clear()."""
    print(f"[NUEVA CONEXION] Conectado desde {addr}")

    # fase de registro (bloqueante)
    try:
        conn.send("USERNAME?".encode("utf-8"))
        username = conn.recv(1024).decode("utf-8").strip()
    except Exception as e:
        print(f"[ERROR] al pedir USERNAME a {addr}: {e}")
        conn.close()
        with lock:
            pause_events.pop(conn, None)
            client_addrs.pop(conn, None)
        return

    with lock:
        if username in clientes.values():
            try:
                conn.send("❌ Nombre de usuario ya en uso, intenta con otro.".encode("utf-8"))
            except:
                pass
            conn.close()
            pause_events.pop(conn, None)
            client_addrs.pop(conn, None)
            return
        clientes[conn] = username

    # usamos timeout corto para que el handler pueda comprobar pause_events periódicamente
    conn.settimeout(1.0)

    print(f"[SERVIDOR] {username} se ha conectado desde {addr}")
    broadcast(f"🔵 {username} se ha unido al chat", conn)

    try:
        while True:
            # espera a que el handler público esté "activo"
            with lock:
                ev = pause_events.get(conn)
            if ev:
                # ev.wait() retorna inmediatamente si event está set.
                ev.wait()

            # intentamos leer (timeout para poder comprobar pausa/cierre)
            try:
                datos = conn.recv(1024)
            except socket.timeout:
                continue
            except Exception:
                break

            if not datos:
                break

            mensaje = datos.decode("utf-8").strip()
            print(f"[{username}]: {mensaje}")

            # Si hay una invitación pendiente PARA ESTA conexión, entregamos la respuesta
            with lock:
                pend = pending_invites.get(conn)
            if pend is not None:
                with lock:
                    pend['answer'] = mensaje
                    pend['event'].set()
                # no procesamos ese texto como mensaje normal
                continue

            # Comando para solicitar canal privado
            if mensaje.startswith("/private"):
                try:
                    _, usernamePrivateChanel = mensaje.split(maxsplit=1)
                    # la invitación se envía y gestiona en otro hilo (no hace recv)
                    threading.Thread(target=PrivateComunication, args=(conn, usernamePrivateChanel), daemon=True).start()
                except ValueError:
                    conn.send("❌ Uso correcto: /private <usuario>".encode("utf-8"))
                continue

            # Mensaje normal -> broadcast
            broadcast(f"[{username}]: {mensaje}", conn)

    finally:
        # desconexión normal (limpieza)
        with lock:
            # si existe en clientes (no siempre, por si ya se limpió)
            if conn in clientes:
                name = clientes.pop(conn)
                print(f"[DESCONECTADO] {name}")
                broadcast(f"🔴 {name} se ha desconectado", conn)
            # limpiar estructuras
            pause_events.pop(conn, None)
            client_addrs.pop(conn, None)
        try:
            conn.close()
        except:
            pass


def PrivateComunication(connSender, usernameReceiver):
    """Envía invitación y, si es aceptada, realiza el chat privado con forwarders."""
    with lock:
        # buscar receptor
        connReceiver = None
        for c, u in clientes.items():
            if u == usernameReceiver:
                connReceiver = c
                break

    if not connReceiver:
        try:
            connSender.send(f"❌ Usuario {usernameReceiver} no encontrado".encode("utf-8"))
        except:
            pass
        return

    usernameSender = clientes.get(connSender, "desconocido")

    # registrar invitación pendiente
    ev = threading.Event()
    with lock:
        pending_invites[connReceiver] = {'event': ev, 'answer': None, 'sender_conn': connSender}

    # enviar invitación textual (cliente debe contestar 's' o 'n')
    try:
        connReceiver.send(f"Deseas establecer un canal privado con {usernameSender}? (s/n)".encode("utf-8"))
        connSender.send(f"📩 Invitación enviada a {usernameReceiver}. Esperando respuesta...".encode("utf-8"))
    except:
        with lock:
            pending_invites.pop(connReceiver, None)
        try:
            connSender.send("El destinatario no respondió la invitación (error de envío).".encode("utf-8"))
        except:
            pass
        return

    # esperar respuesta (timeout configurable)
    responded = ev.wait(timeout=30.0)
    with lock:
        info = pending_invites.pop(connReceiver, None)

    if not responded or not info:
        try:
            connSender.send("⏰ El usuario no respondió la invitación o tardó demasiado.".encode("utf-8"))
        except:
            pass
        return

    answer = (info.get('answer') or '').strip().lower()
    if answer != 's':
        # rechazó
        try:
            connSender.send(f"❌ {usernameReceiver} rechazó la invitación.".encode("utf-8"))
            connReceiver.send("❌ Has rechazado la invitación al canal privado.".encode("utf-8"))
        except:
            pass
        return

    # aceptó -> pausamos los handlers públicos (no los cerramos)
    with lock:
        ev_s = pause_events.get(connSender)
        ev_r = pause_events.get(connReceiver)
    if ev_s:
        ev_s.clear()
    if ev_r:
        ev_r.clear()

    # desactivamos timeouts para el modo privado (bloqueante)
    try:
        connSender.settimeout(None)
        connReceiver.settimeout(None)
    except:
        pass

    # ejecutamos chat privado (dos forwarders que permiten mensajes consecutivos)
    try:
        ConnectTwoClients(connSender, connReceiver)
    finally:
        # restauramos timeouts y reanudamos handlers públicos
        try:
            connSender.settimeout(1.0)
            connReceiver.settimeout(1.0)
        except:
            pass
        if ev_s:
            ev_s.set()
        if ev_r:
            ev_r.set()


def ConnectTwoClients(conn1, conn2):
    """Chat privado con dos hilos de forwarding simultáneo."""
    with lock:
        username1 = clientes.get(conn1, "desconocido")
        username2 = clientes.get(conn2, "desconocido")

    end_event = threading.Event()

    def forwarder(src, dst, src_name, dst_name):
        while not end_event.is_set():
            try:
                data = src.recv(1024)
            except Exception:
                end_event.set()
                break
            if not data:
                end_event.set()
                break
            text = data.decode("utf-8").strip()
            if text.lower() == "/end":
                # avisos y señal de cierre
                try:
                    src.send("🔴 Has salido del chat privado.".encode("utf-8"))
                    dst.send(f"🔴 {src_name} salió del chat privado.".encode("utf-8"))
                except:
                    pass
                end_event.set()
                break
            # reenviamos al otro
            try:
                dst.send(f"[Privado {src_name}]: {text}".encode("utf-8"))
            except:
                end_event.set()
                break

    # avisos iniciales
    try:
        conn1.send(f"🔒 Canal privado con {username2} iniciado. Escribe '/end' para salir.".encode("utf-8"))
        conn2.send(f"🔒 Canal privado con {username1} iniciado. Escribe '/end' para salir.".encode("utf-8"))
    except:
        pass

    t1 = threading.Thread(target=forwarder, args=(conn1, conn2, username1, username2), daemon=True)
    t2 = threading.Thread(target=forwarder, args=(conn2, conn1, username2, username1), daemon=True)
    t1.start()
    t2.start()
    # esperamos a que termine alguno
    t1.join()
    t2.join()

    print(f"[PRIVADO] Chat entre {username1} y {username2} terminado.")


if __name__ == "__main__":
    iniciar_servidor()
