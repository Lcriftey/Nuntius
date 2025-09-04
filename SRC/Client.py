#Este archivo se encargara de manejar toda la logica detras de los clientes
import socket
import threading

# Dirección y puerto del servidor
HOST = "192.168.0.21"
PORT = 5000

def recibir_mensajes(sock):
    while True:
        try:
            msg = sock.recv(1024).decode("utf-8")
            if msg == "USERNAME?":
                sock.send(username.encode("utf-8"))
            else:
                print(msg)
        except:
            print("❌ Conexión cerrada por el servidor")
            sock.close()
            break


# Pedir nombre antes de conectar
username = input("Ingresa tu nombre de usuario: ")

# Crear socket y conectar
client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client.connect((HOST, PORT))

# Hilo para escuchar mensajes
thread = threading.Thread(target=recibir_mensajes, args=(client,))
thread.start()

# Enviar mensajes desde consola
while True:
    msg = input()
    if msg.lower() == "salir":
        client.close()
        break
    client.send(msg.encode("utf-8"))
