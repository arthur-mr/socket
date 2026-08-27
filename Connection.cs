using System.Net;
using System.Net.Sockets;

namespace SocketChat;

public static class Conexao
{
    private static readonly TimeSpan TempoLimiteConexao = TimeSpan.FromSeconds(5);

    public static Socket CriarListener(int porta)
    {
        var listener = new Socket(
            addressFamily: AddressFamily.InterNetwork,
            socketType: SocketType.Stream,
            protocolType: ProtocolType.Tcp);

        listener.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
        listener.Bind(new IPEndPoint(IPAddress.Any, porta));
        listener.Listen(100);
        return listener;
    }

    public static async Task<Socket> ConectarAsync(int portaDoAmiguinho, CancellationToken cancellationToken)
    {
        var socket = new Socket(
            addressFamily: AddressFamily.InterNetwork,
            socketType: SocketType.Stream,
            protocolType: ProtocolType.Tcp)
        { NoDelay = true };

        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TempoLimiteConexao);
            await socket.ConnectAsync(Convencoes.IP_PADRAO, portaDoAmiguinho, timeout.Token);
            return socket;
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }
}
