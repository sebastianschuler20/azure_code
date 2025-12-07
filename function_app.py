import logging
import os
import random
import json

import azure.functions as func
from azure.storage.blob import BlobServiceClient
from azure.iot.device import IoTHubDeviceClient, Message
from azure.iot.device import exceptions as iot_exceptions


app = func.FunctionApp()

# ------------------ Konstanten ------------------ #
W_NOMINAL = 10.0
TOL_GOOD = 0.2

FAULT_PROB_INITIAL = 0.05
FAULT_PROB_MAX     = 0.80
FAULT_PROB_MIN     = 0.01
FAULT_PROB_STEP_UP = 0.02

UNPROCESSED_CONTAINER = "screws-unprocessed"

# Wie viele Bilder pro Timer-Aufruf verarbeitet werden sollen
BATCH_SIZE_PER_TICK = 1

# Name der Umgebungsvariable für die IoT-Hub-Device-Connection-String
IOTHUB_DEVICE_CONN_ENV = "IOTHUB_DEVICE_CONNECTION_STRING"

current_fault_prob = FAULT_PROB_INITIAL


# ------------------ Hilfsfunktionen: Blob ------------------ #
def get_blob_service_client() -> BlobServiceClient:
    conn_str = os.getenv("stscrewsdev_STORAGE")
    if not conn_str:
        raise RuntimeError("Environment variable 'stscrewsdev_STORAGE' not set.")
    return BlobServiceClient.from_connection_string(conn_str)


def generate_weight_with_wear() -> tuple[float, bool, float, float]:
    global current_fault_prob

    prob_used = current_fault_prob
    exceeds = random.random() < current_fault_prob

    if exceeds:
        direction = random.choice([-1, 1])
        deviation = direction * random.uniform(TOL_GOOD + 0.05, 2.0)
        current_fault_prob = min(FAULT_PROB_MAX, current_fault_prob + FAULT_PROB_STEP_UP)
    else:
        deviation = random.uniform(-TOL_GOOD, TOL_GOOD)
        # optionaler „Selbstheilungseffekt“
        # current_fault_prob = max(FAULT_PROB_MIN, current_fault_prob - FAULT_PROB_STEP_UP / 5)

    weight = W_NOMINAL + deviation
    return weight, exceeds, deviation, prob_used


def pick_random_blob_from_folders(
    blob_service: BlobServiceClient,
    container_name: str
):
    """
    Wählt zufällig einen Ordner und daraus zufällig ein Blob.
    Rückgabe: (blob_props, blob_bytes) oder (None, None)
    """
    container_client = blob_service.get_container_client(container_name)
    blobs = list(container_client.list_blobs())

    if not blobs:
        return None, None

    folders = {}
    for b in blobs:
        name = b.name
        folder = name.split("/", 1)[0] if "/" in name else ""
        folders.setdefault(folder, []).append(b)

    chosen_folder = random.choice(list(folders.keys()))
    chosen_blob_props = random.choice(folders[chosen_folder])
    blob_name = chosen_blob_props.name

    logging.info(f"Picked folder '{chosen_folder}', blob '{blob_name}'.")

    downloader = container_client.download_blob(blob_name)
    blob_bytes = downloader.readall()

    return chosen_blob_props, blob_bytes


# ------------------ Hilfsfunktionen: IoT Hub ------------------ #
def get_iothub_device_client() -> IoTHubDeviceClient:
    conn_str = os.getenv(IOTHUB_DEVICE_CONN_ENV)
    if not conn_str:
        raise RuntimeError(
            f"Environment variable '{IOTHUB_DEVICE_CONN_ENV}' not set."
        )
    client = IoTHubDeviceClient.create_from_connection_string(conn_str)
    # WICHTIG: explizit verbinden
    client.connect()
    return client


def send_measurement_to_iothub(
    iothub_client: IoTHubDeviceClient,
    payload: dict
) -> None:
    """
    Sendet die Messdaten als JSON-Nachricht an den IoT Hub.
    Versucht bei NoConnectionError einmalig zu reconnecten.
    """
    message_json = json.dumps(payload)
    msg = Message(message_json)
    msg.content_type = "application/json"
    msg.content_encoding = "utf-8"

    logging.info(f"Sending message to IoT Hub: {message_json}")

    try:
        iothub_client.send_message(msg)
    except iot_exceptions.NoConnectionError:
        logging.warning("IoT Hub client not connected. Reconnecting and retrying once...")
        try:
            iothub_client.connect()
            iothub_client.send_message(msg)
        except Exception as e:
            logging.error(f"Failed to send message after reconnect: {e}")
            raise
    else:
        logging.info("Message successfully sent to IoT Hub.")
    logging.info("Message successfully sent to IoT Hub.")


# ------------------ Verarbeitung eines Blobs ------------------ #
def process_one_blob(
    blob_service: BlobServiceClient,
    iothub_client: IoTHubDeviceClient
) -> bool:
    """
    Verarbeitet genau ein zufälliges Blob aus dem UNPROCESSED_CONTAINER.
    Statt ein neues Blob zu erzeugen, wird eine JSON-Nachricht mit
    den Metadaten an den IoT Hub gesendet.
    Rückgabe: True, wenn ein Blob verarbeitet wurde, sonst False.
    """
    chosen_blob_props, blob_bytes = pick_random_blob_from_folders(
        blob_service, UNPROCESSED_CONTAINER
    )

    if chosen_blob_props is None:
        logging.info("No blobs left in unprocessed container.")
        return False

    source_blob_name = chosen_blob_props.name
    source_blob_client = blob_service.get_blob_client(
        container=UNPROCESSED_CONTAINER,
        blob=source_blob_name
    )
    source_blob_url = source_blob_client.url  # ggf. später mit SAS erweitern

    # Gewicht simulieren
    weight, exceeded, deviation, prob_used = generate_weight_with_wear()
    quality = "bad" if exceeded else "good"

    logging.info(
        f"Generated weight for '{source_blob_name}': "
        f"{weight:.3f} g (Δ={deviation:+.3f} g, "
        f"tolerance_exceeded={exceeded}, fault_prob_used={prob_used:.3f}, "
        f"quality={quality})"
    )

    # JSON-Payload für den IoT Hub
    payload = {
        "weight_g": round(weight, 3),
        "deviation_g": round(deviation, 3),
        "tolerance_exceeded": exceeded,
        "quality": quality,
        "fault_prob_used": round(prob_used, 3),
        "source": {
            "container": UNPROCESSED_CONTAINER,
            "blob_name": source_blob_name,
            "url": source_blob_url,
        },
        # Optional: zusätzliche Infos (z.B. Größe in Bytes)
        "blob_size_bytes": len(blob_bytes) if blob_bytes is not None else None,
    }

    # Nachricht an IoT Hub senden
    send_measurement_to_iothub(iothub_client, payload)

    return True


# ------------------ TIMER-TRIGGER FUNCTION ------------------ #
@app.function_name(name="ScrewProcessorTimer")
@app.schedule(
    schedule="*/1 * * * * *",  # dein Intervall
    arg_name="mytimer",
    run_on_startup=False,
    use_monitor=False,
)
def ScrewProcessorTimer(mytimer: func.TimerRequest) -> None:
    logging.info("Timer trigger fired for ScrewProcessorTimer.")

    try:
        blob_service = get_blob_service_client()
    except RuntimeError as e:
        logging.error(str(e))
        return

    try:
        iothub_client = get_iothub_device_client()
    except RuntimeError as e:
        logging.error(str(e))
        return

    processed_count = 0
    try:
        for _ in range(BATCH_SIZE_PER_TICK):
            ok = process_one_blob(blob_service, iothub_client)
            if not ok:
                break
            processed_count += 1
    finally:
        # sauber trennen
        try:
            iothub_client.disconnect()
        except Exception as e:
            logging.warning(f"Error while disconnecting IoT Hub client: {e}")

    logging.info(f"Timer run finished. Processed {processed_count} blob(s).")


