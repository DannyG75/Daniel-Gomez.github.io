/*
 * Multi-node ESP-NOW Communication Implementation
 *
 * This implementation provides a communication system between multiple ESP32 nodes
 * using ESP-NOW protocol. It includes:
 * - Automatic peer discovery and management
 * - Reliable message delivery with sequence numbers
 * - Support for different message types (discovery, data, acknowledgment)
 * - Automatic cleanup of disconnected peers
 * - Queue-based message handling
 */

#include <string.h>
#include "esp_wifi.h"
#include "esp_now.h"
#include "esp_log.h"
#include "esp_err.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "nvs_flash.h"
#include "driver/i2c.h"

// Tag used for ESP logging
#define TAG "ESP_NOW"

// Message type strings
#define HELLO_MSG "HELLO"      // Used in discovery broadcasts
#define WELCOME_MSG "WELCOME"   // Response to HELLO messages
#define DATA_MSG "DATA"        // Indicator for data messages

// System configuration constants
#define MAX_PEERS 20           // Max number of peers we can track
#define MAX_MESSAGE_LEN 250    // Max payload size for one packet

// MAC addresses
static uint8_t broadcastAddress[] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}; // Send to all address
static uint8_t myMac[6]; // This devices's unique MAC address

static float g_temperature = 0.0f;
static float g_humidity    = 0.0f;

// === AHT10 I2C CONFIG ===
#define I2C_MASTER_NUM      I2C_NUM_0
#define I2C_MASTER_SDA_IO  21
#define I2C_MASTER_SCL_IO  22
#define I2C_MASTER_FREQ_HZ 100000

#define AHT10_ADDR 0x38


/*
  Defines the different types of messages that can be exchanged between nodes:
 - HELLO: Broadcast message for peer discovery
 - WELCOME: Direct response to HELLO for establishing bi-directional communication
 - DATA: User data transmission between peers
 - ACK: Acknowledgment of received messages
 */
typedef enum {
    MSG_TYPE_HELLO = 0,    // Broadcast discovery message
    MSG_TYPE_WELCOME = 1,  // Response to HELLO, confirms reception
    MSG_TYPE_DATA = 2,     // Contains actual payload data
    MSG_TYPE_ACK = 3       // Acknowledges received messages
} message_type_t;


/*
 Structure for tracking information about known peers
    Each entry holds:
 - MAC address of the peer
 - Last time we heard from them
 - Whether they're still considered active
 */
typedef struct {
    uint8_t mac[6];        // Peer's MAC address
    uint32_t last_seen;    // Timestamp (FreeRTOS ticks) when last message received
    bool active;           // True = valid, false = cleared
} peer_info_t;


/*
 Full packet structure for all messages
    Every message (HELLO, WELCOME, DATA, ACK) uses this format
 */
typedef struct {
    message_type_t type;            // Type of message (HELLO, WELCOME, DATA, ACK)
    uint8_t sender_mac[6];          // MAC address of sending node
    uint8_t target_mac[6];          // MAC address of intended recipient (or broadcast)
    uint32_t sequence;              // Sequence number for message ordering/tracking
    uint16_t data_len;              // Length of data payload in bytes
    uint8_t data[MAX_MESSAGE_LEN];  // Variable length payload data
} esp_now_packet_t;


/*
Message structure for internal message queue

Used to queue messages from application code to the communication task.
This is what goes inside our FreeRTOS queue before being sent

Total size: 6 + 2 + MAX_MESSAGE_LEN bytes + message_type_t
 */
typedef struct {
    message_type_t type;            // Type of message to send
    uint8_t target_mac[6];          // Destination MAC address
    uint16_t data_len;              // Length of data payload
    uint8_t data[MAX_MESSAGE_LEN];  // Data to be sent
} queue_message_t;


// Global variables
static peer_info_t peers[MAX_PEERS] = {0};
static uint32_t msg_sequence = 0; // Increments each time a message is sent
static QueueHandle_t msg_queue = NULL; // USed for queued outgoing messages

// Forward declarations 
static void send_hello_task(void *pvParam);
static void send_welcome(const uint8_t *dest_mac);
static void communication_task(void *pvParam);
static void test_data_task(void *pvParam);
static void espnow_recv_cb(const esp_now_recv_info_t *recv_info, const uint8_t *data, int len);
static bool add_or_update_peer(const uint8_t *mac_addr);
static void cleanup_stale_peers(void);
static esp_err_t send_data_to_peer(const uint8_t *peer_mac, const uint8_t *data, size_t len);
static void handle_data_message(const esp_now_packet_t *pkt);

/*
 Add a new peer or update an existing peer's last seen time

This function manages the peer table by:
1. Updating last_seen time if peer exists
2. Finding an empty slot for new peers
3. Synchronizing with ESP-NOW's peer list

@return true if peer was added or updated successfully, false otherwise
 */
static bool add_or_update_peer(const uint8_t *mac_addr) {
    if (!mac_addr) return false;
    
    // First see if peer already exists
    for (int i = 0; i < MAX_PEERS; i++) {
        if (peers[i].active && memcmp(peers[i].mac, mac_addr, 6) == 0) {
            // Update last seen timestamp for existing peer
            peers[i].last_seen = xTaskGetTickCount();
            return true;
        }
    }
    
    // If not found, grab an open slot for a new one
    for (int i = 0; i < MAX_PEERS; i++) {
        if (!peers[i].active) {
            // Initialize new peer entry
            memcpy(peers[i].mac, mac_addr, 6);
            peers[i].last_seen = xTaskGetTickCount();
            peers[i].active = true;
            
            // Ensure peer is in ESP-NOW peer list for sending messages
            if (!esp_now_is_peer_exist(mac_addr)) {
                esp_now_peer_info_t peer = {0};
                memcpy(peer.peer_addr, mac_addr, 6);
                peer.channel = 0;        // Use current WiFi channel
                peer.encrypt = false;    // No encryption (can be enabled if needed)
                
                if (esp_now_add_peer(&peer) != ESP_OK) {
                    ESP_LOGW(TAG, "Failed to add peer to ESP-NOW");
                    return false;
                }
            }
            return true;
        }
    }
    
    // If we reach here, the table is full
    ESP_LOGW(TAG, "No space for new peer");
    return false;
}


/**
 Remove peers that haven't been seen recently

 - Scans the peer table for entries that haven't been updated within
 PEER_TIMEOUT milliseconds. 
 - Removes stale peers from both our table and the ESP-NOW peer list.

 This helps maintain an accurate list of currently available peers
 and prevents the peer table from filling up with inactive nodes.
 */
static void cleanup_stale_peers(void) {
    uint32_t current_time = xTaskGetTickCount();
    const uint32_t PEER_TIMEOUT = pdMS_TO_TICKS(30000); // 30 seconds timeout
    
    for (int i = 0; i < MAX_PEERS; i++) {
        if (peers[i].active) {
            // Check if peer has timed out
            if ((current_time - peers[i].last_seen) > PEER_TIMEOUT) {
                ESP_LOGI(TAG, "Removing stale peer %02X:%02X:%02X:%02X:%02X:%02X",
                         peers[i].mac[0], peers[i].mac[1], peers[i].mac[2],
                         peers[i].mac[3], peers[i].mac[4], peers[i].mac[5]);
                
                // Remove from ESP-NOW peer list and mark inactive in our table
                esp_now_del_peer(peers[i].mac);
                peers[i].active = false;
            }
        }
    }
}

/**
 Send a data message to a specific peer
 
 Creates and sends an ESP-NOW packet containing user data to a specific peer.
 Handles packet formation including:
 - Setting message type and sequence number
 - Adding sender and target MAC addresses
 - Copying the payload data
 
 peer_mac MAC address of the destination peer
 data Pointer to the data to send
 len Length of the data in bytes
 
@return ESP_OK if sent successfully, error code otherwise
 */
static esp_err_t send_data_to_peer(const uint8_t *peer_mac, const uint8_t *data, size_t len) {
    // Validate parameters
    if (!peer_mac || !data || len > MAX_MESSAGE_LEN) return ESP_ERR_INVALID_ARG;
    
    // Prepare packet structure
    esp_now_packet_t pkt = {0};
    pkt.type = MSG_TYPE_DATA;
    memcpy(pkt.sender_mac, myMac, 6);
    memcpy(pkt.target_mac, peer_mac, 6);
    pkt.sequence = msg_sequence++;  // Increment sequence for message ordering
    pkt.data_len = len;
    memcpy(pkt.data, data, len);
    
    // Send via ESP-NOW
    return esp_now_send(peer_mac, (uint8_t *)&pkt, sizeof(pkt));
}

/**
 Handle incoming data messages from peers

 Processes received data messages by:
 1. Logging the received data
 2. Updating the sender's last_seen timestamp
 3. Could be extended to:
 - Send acknowledgments
 - Forward to application layer
 - Handle different data types

 pkt Pointer to the received packet structure
 */
static void handle_data_message(const esp_now_packet_t *pkt) {
    if (!pkt) return;
    
    // Log received data
    ESP_LOGI(TAG, "Data from %02X:%02X:%02X:%02X:%02X:%02X: %.*s",
             pkt->sender_mac[0], pkt->sender_mac[1], pkt->sender_mac[2],
             pkt->sender_mac[3], pkt->sender_mac[4], pkt->sender_mac[5],
             pkt->data_len, pkt->data);
             
    // Update peer's last seen time
    add_or_update_peer(pkt->sender_mac);
}

/*
 Message task that sends periodic messages to all peers
 
 This task demonstrates the multi-node communication by:
 1. Waiting for initial peer discovery (5 seconds)
 2. Creating a test message that includes the sender's MAC
 3. Sending this message to all known peers every 10 seconds
 4. Logging success/failure for each peer
 
 */
static void message_task(void *pvParam) {
    // Wait for initial setup and peer discovery
    vTaskDelay(pdMS_TO_TICKS(5000));

    // Prepare the test message with this node's MAC
    char test_message[64];
    snprintf(test_message, sizeof(test_message),
            "Temp: %.2f C | Hum: %.2f %%",
            g_temperature, g_humidity);


    queue_message_t msg = {
        .type = MSG_TYPE_DATA,
        .data_len = strlen(test_message)
    };
    memcpy(msg.data, test_message, msg.data_len);

    // Main task loop
    while (true) {
        ESP_LOGI(TAG, "Sending test messages to all peers");
        
        // Try to send to all active peers
        int sent_count = 0;
        for (int i = 0; i < MAX_PEERS; i++) {
            if (peers[i].active) {
                // Prepare message for this peer
                memcpy(msg.target_mac, peers[i].mac, 6);
                
                // Try to queue the message
                if (xQueueSend(msg_queue, &msg, pdMS_TO_TICKS(100)) == pdTRUE) {
                    sent_count++;
                    ESP_LOGI(TAG, "Queued message for peer %02X:%02X:%02X:%02X:%02X:%02X",
                            peers[i].mac[0], peers[i].mac[1], peers[i].mac[2],
                            peers[i].mac[3], peers[i].mac[4], peers[i].mac[5]);
                } else {
                    ESP_LOGW(TAG, "Failed to queue message for peer %02X:%02X:%02X:%02X:%02X:%02X",
                            peers[i].mac[0], peers[i].mac[1], peers[i].mac[2],
                            peers[i].mac[3], peers[i].mac[4], peers[i].mac[5]);
                }
            }
        }
        
        ESP_LOGI(TAG, "Queued messages for %d peers", sent_count);
        
        // Wait before next round of messages
        vTaskDelay(pdMS_TO_TICKS(10000));  // 10 seconds
    }
}

// Main communication task for handling outgoing messages
// This FreeRTOS task is responsible for:
// 1. Processing outgoing messages from the message queue
// 2. Periodic cleanup of stale peers
// 3. Error handling and logging of communication issues
//
// The task runs continuously and:
// - Checks for messages to send every 1 second
// - Performs peer cleanup every 10 seconds
// - Handles different message types appropriately
//
static void communication_task(void *pvParam) {
    queue_message_t msg;
    const TickType_t CLEANUP_INTERVAL = pdMS_TO_TICKS(10000); // 10 seconds
    TickType_t last_cleanup = xTaskGetTickCount();
    
    // Task main loop
    while (true) {
        // Check if it's time to cleanup stale peers
        if ((xTaskGetTickCount() - last_cleanup) > CLEANUP_INTERVAL) {
            cleanup_stale_peers();
            last_cleanup = xTaskGetTickCount();
        }
        
        // Wait for a message from the queue (timeout after 1 second)
        if (xQueueReceive(msg_queue, &msg, pdMS_TO_TICKS(1000)) == pdTRUE) {
            switch (msg.type) {
                case MSG_TYPE_DATA:
                    // Handle outgoing data message
                    esp_err_t err = send_data_to_peer(msg.target_mac, msg.data, msg.data_len);
                    if (err != ESP_OK) {
                        ESP_LOGW(TAG, "Failed to send data: %s", esp_err_to_name(err));
                        // Could implement retry logic here if needed
                    }
                    break;
                    
                default:
                    ESP_LOGW(TAG, "Unknown message type in queue: %d", msg.type);
                    break;
            }
        }
        // No message received - continue with next iteration
        // This allows regular peer cleanup without blocking too long
    }
}
// Initialize I2C for AHT10 sensor
static void i2c_master_init(void)
{
    i2c_config_t conf = {
        .mode = I2C_MODE_MASTER,
        .sda_io_num = I2C_MASTER_SDA_IO,
        .scl_io_num = I2C_MASTER_SCL_IO,
        .sda_pullup_en = GPIO_PULLUP_ENABLE,
        .scl_pullup_en = GPIO_PULLUP_ENABLE,
        .master.clk_speed = I2C_MASTER_FREQ_HZ,
    };

    i2c_param_config(I2C_MASTER_NUM, &conf);
    i2c_driver_install(I2C_MASTER_NUM, conf.mode, 0, 0, 0);
}
// Initialize AHT10 sensor
static esp_err_t aht10_init(void)
{
    uint8_t cmd[] = {0xE1, 0x08, 0x00};
    return i2c_master_write_to_device(
        I2C_MASTER_NUM,
        AHT10_ADDR,
        cmd,
        sizeof(cmd),
        pdMS_TO_TICKS(100)
    );
}
// Read temperature and humidity from AHT10 sensor
static esp_err_t aht10_read(float *temp, float *hum)
{
    uint8_t trigger[] = {0xAC, 0x33, 0x00};
    uint8_t data[6];

    ESP_ERROR_CHECK(i2c_master_write_to_device(
        I2C_MASTER_NUM,
        AHT10_ADDR,
        trigger,
        sizeof(trigger),
        pdMS_TO_TICKS(100)
    ));

    vTaskDelay(pdMS_TO_TICKS(80));

    ESP_ERROR_CHECK(i2c_master_read_from_device(
        I2C_MASTER_NUM,
        AHT10_ADDR,
        data,
        sizeof(data),
        pdMS_TO_TICKS(100)
    ));

    uint32_t raw_hum =
        ((uint32_t)data[1] << 12) |
        ((uint32_t)data[2] << 4) |
        (data[3] >> 4);

    uint32_t raw_temp =
        ((uint32_t)(data[3] & 0x0F) << 16) |
        ((uint32_t)data[4] << 8) |
        data[5];

    *hum  = ((float)raw_hum / 1048576.0f) * 100.0f;
    *temp = ((float)raw_temp / 1048576.0f) * 200.0f - 50.0f;

    return ESP_OK;
}

// Task to periodically read temperature and humidity
static void temperature_task(void *pvParam)
{
    i2c_master_init();

    if (aht10_init() != ESP_OK) {
        ESP_LOGE(TAG, "AHT10 not detected");
        vTaskDelete(NULL);
    }

    ESP_LOGI(TAG, "AHT10 initialized");

    while (true) {
        if (aht10_read(&g_temperature, &g_humidity) == ESP_OK) {
            ESP_LOGI(TAG, "Temp: %.2f C | Hum: %.2f %%",
                     g_temperature, g_humidity);
        }
        vTaskDelay(pdMS_TO_TICKS(2000));
    }
}

void app_main(void)
{
    // Init WiFi in STA mode
    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();

    ESP_ERROR_CHECK(nvs_flash_init());
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_start());
    ESP_ERROR_CHECK(esp_wifi_get_mac(WIFI_IF_STA, myMac));
    ESP_LOGI(TAG, "My MAC: %02X:%02X:%02X:%02X:%02X:%02X",
             myMac[0], myMac[1], myMac[2], myMac[3], myMac[4], myMac[5]);

    // Init ESPNOW
    ESP_ERROR_CHECK(esp_now_init());
    ESP_ERROR_CHECK(esp_now_register_recv_cb(espnow_recv_cb));

    // Create message queue for communication task
    msg_queue = xQueueCreate(10, sizeof(queue_message_t));
    if (msg_queue == NULL) {
        ESP_LOGE(TAG, "Failed to create message queue");
        return;
    }

    // Start communication task
    xTaskCreate(communication_task, "communication_task", 4096, NULL, 5, NULL);

    // Add broadcast peer so we can send discovery packets
    esp_now_peer_info_t broadcastPeer = {0};
    memcpy(broadcastPeer.peer_addr, broadcastAddress, 6);
    broadcastPeer.channel = 0;    // use current channel
    broadcastPeer.encrypt = false;
    if (!esp_now_is_peer_exist(broadcastAddress)) {
        esp_err_t r = esp_now_add_peer(&broadcastPeer);
        if (r == ESP_OK) {
            ESP_LOGI(TAG, "Added broadcast peer");
        } else if (r == ESP_ERR_ESPNOW_EXIST) {
            ESP_LOGI(TAG, "Broadcast peer already exists");
        } else {
            ESP_LOGW(TAG, "Failed to add broadcast peer: %s", esp_err_to_name(r));
        }
    }

    // Periodically broadcast HELLO messages
    xTaskCreate(send_hello_task, "send_hello_task", 4096, NULL, 5, NULL);
    // Create task for reading temperature and humidity
    xTaskCreate(temperature_task, "temperature_task", 4096, NULL, 5, NULL);
    // Create task for testing data messages
    xTaskCreate(message_task, "message_task", 4096, NULL, 5, NULL);
}




/*
 Send HELLO broadcast every few seconds
 */
static void send_hello_task(void *pvParam)
{
    esp_now_packet_t pkt = {0};
    pkt.type = MSG_TYPE_HELLO;
    memcpy(pkt.sender_mac, myMac, 6);
    memcpy(pkt.target_mac, broadcastAddress, 6);
    pkt.data_len = strlen(HELLO_MSG);
    memcpy(pkt.data, HELLO_MSG, pkt.data_len);

    while (true) {
        pkt.sequence = msg_sequence++;  // Update sequence number
        esp_err_t result = esp_now_send(broadcastAddress, (uint8_t *)&pkt, sizeof(pkt));
        if (result == ESP_OK) {
            ESP_LOGI(TAG, "Broadcasted HELLO");
        } else {
            ESP_LOGE(TAG, "HELLO send failed: %s", esp_err_to_name(result));
        }
        vTaskDelay(pdMS_TO_TICKS(5000)); // Every 5 seconds
    }
}

/*
 Send WELCOME back to a newly discovered node
 */
static void send_welcome(const uint8_t *dest_mac)
{
    if (!dest_mac) return;

    esp_now_packet_t pkt = {0};
    pkt.type = MSG_TYPE_WELCOME;
    memcpy(pkt.sender_mac, myMac, 6);
    memcpy(pkt.target_mac, dest_mac, 6);
    pkt.data_len = strlen(WELCOME_MSG);
    memcpy(pkt.data, WELCOME_MSG, pkt.data_len);
    pkt.sequence = msg_sequence++;

    if (!esp_now_is_peer_exist(dest_mac)) {
        esp_now_peer_info_t peer = {0};
        memcpy(peer.peer_addr, dest_mac, 6);
        peer.channel = 0;
        peer.encrypt = false;
        esp_err_t r = esp_now_add_peer(&peer);
        if (r == ESP_OK) {
            ESP_LOGI(TAG, "Added new peer %02X:%02X:%02X:%02X:%02X:%02X",
                     dest_mac[0], dest_mac[1], dest_mac[2],
                     dest_mac[3], dest_mac[4], dest_mac[5]);
        } else {
            ESP_LOGW(TAG, "Failed to add peer: %s", esp_err_to_name(r));
        }
    }

    esp_err_t res = esp_now_send(dest_mac, (uint8_t *)&pkt, sizeof(pkt));
    if (res == ESP_OK) {
        ESP_LOGI(TAG, "Sent WELCOME to %02X:%02X:%02X:%02X:%02X:%02X",
                 dest_mac[0], dest_mac[1], dest_mac[2],
                 dest_mac[3], dest_mac[4], dest_mac[5]);
    } else {
        ESP_LOGE(TAG, "WELCOME send failed: %s", esp_err_to_name(res));
    }
}

/*
 * Called whenever any ESP-NOW message is received
 *
 * New API: first arg is esp_now_recv_info_t*
 */
/*
 ESP-NOW receive callback function
 
 This callback is invoked by ESP-NOW whenever a message is received.
 It handles all incoming message types:
 - HELLO: Peer discovery broadcasts
 - WELCOME: Response to HELLO messages
 - DATA: Application data messages
 - ACK: Message acknowledgments
 
  The function:
 1. Validates received data
 2. Updates peer information
 3. Processes messages according to type
 4. Handles any required responses
 
  recv_info Information about the sender and message
  data Pointer to received message data
  len Length of received data in bytes
 */
static void espnow_recv_cb(const esp_now_recv_info_t *recv_info,
                           const uint8_t *data, int len)
{
    // Validate received data
    if (!recv_info || !data) return;
    if (len != sizeof(esp_now_packet_t)) {
        ESP_LOGW(TAG, "Received unexpected packet size: %d", len);
        return;
    }

    // Extract sender information and message data
    const uint8_t *mac_addr = recv_info->src_addr;
    const esp_now_packet_t *pkt = (const esp_now_packet_t *)data;

    // Process message based on type
    switch (pkt->type) {
        case MSG_TYPE_HELLO:
            // Handle peer discovery broadcast
            ESP_LOGI(TAG, "Received HELLO from %02X:%02X:%02X:%02X:%02X:%02X",
                     mac_addr[0], mac_addr[1], mac_addr[2],
                     mac_addr[3], mac_addr[4], mac_addr[5]);
            send_welcome(mac_addr);        // Send welcome response
            add_or_update_peer(mac_addr);  // Add to peer list
            break;

        case MSG_TYPE_WELCOME:
            // Handle welcome response
            ESP_LOGI(TAG, "Received WELCOME from %02X:%02X:%02X:%02X:%02X:%02X",
                     mac_addr[0], mac_addr[1], mac_addr[2],
                     mac_addr[3], mac_addr[4], mac_addr[5]);
            add_or_update_peer(mac_addr);  // Ensure peer is in our list
            break;

        case MSG_TYPE_DATA:
            // Process received data message
            handle_data_message(pkt);
            break;

        case MSG_TYPE_ACK:
            // Log acknowledgment receipt
            ESP_LOGI(TAG, "Received ACK for sequence %u from %02X:%02X:%02X:%02X:%02X:%02X",
                     pkt->sequence,
                     mac_addr[0], mac_addr[1], mac_addr[2],
                     mac_addr[3], mac_addr[4], mac_addr[5]);
            break;

        default:
            // Handle unknown message types
            ESP_LOGW(TAG, "Received unknown message type: %d", pkt->type);
            break;
    }
}
