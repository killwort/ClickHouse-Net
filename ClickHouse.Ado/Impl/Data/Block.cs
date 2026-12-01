using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace ClickHouse.Ado.Impl.Data; 

internal class Block {
    public string Name { get; set; } = "";
    public BlockInfo BlockInfo { get; set; } = new();

    public int Rows => Columns.Count > 0 ? Columns.First().Type.Rows : 0;

    public List<ColumnInfo> Columns { get; } = new();

    internal async Task Write(ProtocolFormatter formatter, CancellationToken cToken) {
        await formatter.WriteUInt((int)ClientMessageType.Data, cToken).ConfigureAwait(false);
        if (formatter.ServerInfo.Build >= ProtocolCaps.DbmsMinRevisionWithTemporaryTables)
            await formatter.WriteString(Name, cToken).ConfigureAwait(false);
        using (formatter.Compression) {
            if (formatter.ClientInfo.ClientRevision >= ProtocolCaps.DbmsMinRevisionWithBlockInfo) await BlockInfo.Write(formatter, cToken).ConfigureAwait(false);

            await formatter.WriteUInt(Columns.Count, cToken).ConfigureAwait(false);
            await formatter.WriteUInt(Rows, cToken).ConfigureAwait(false);

            foreach (var column in Columns) await column.Write(formatter, Rows, cToken).ConfigureAwait(false);
        }
    }

    public static async Task<Block> Read(ProtocolFormatter formatter, CancellationToken cToken) {
        var rv = new Block();
        if (formatter.ServerInfo.Build >= ProtocolCaps.DbmsMinRevisionWithTemporaryTables)
            await formatter.ReadString(cToken).ConfigureAwait(false);
        using (formatter.Decompression) {
            if (formatter.ServerInfo.Build >= ProtocolCaps.DbmsMinRevisionWithBlockInfo)
                rv.BlockInfo = await BlockInfo.Read(formatter, cToken).ConfigureAwait(false);

            var cols = await formatter.ReadUInt(cToken).ConfigureAwait(false);
            var rows = await formatter.ReadUInt(cToken).ConfigureAwait(false);
            for (var i = 0; i < cols; i++) rv.Columns.Add(await ColumnInfo.Read(formatter, (int)rows, cToken).ConfigureAwait(false));
        }

        return rv;
    }
}