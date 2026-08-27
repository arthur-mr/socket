namespace SocketChat;

public class Mensagem
{
    public TipoMensagem Tipo { get; set; }
    public string NomeRemetente { get; set; } = string.Empty;
    public int PortaEscutaRemetente { get; set; }
    public string Conteudo { get; set; } = string.Empty;
    public List<PeerInfo>? Peers { get; set; }
}
