using System.Net.Sockets;

namespace SocketChat;

public class PeerConectado
{
    public required Socket Socket { get; init; }
    public required string Host { get; init; }
    public required int PortaDeEscuta { get; init; }
    public required string Nome { get; init; }
    public required CancellationTokenSource CancellationToken { get; init; }
    public PeerInfo ParaInfo() => new(Host, PortaDeEscuta, Nome);
}
