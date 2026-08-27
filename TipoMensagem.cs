using System.Text.Json.Serialization;

namespace SocketChat;

[JsonConverter(typeof(JsonStringEnumConverter))]
public enum TipoMensagem
{
    Chat,
    Handshake,
    PeerList,
    Disconnect
}