using TinyDb.Storage;
using TinyDb.Core;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace TinyDb.Tests.Storage;

public class WriteAheadLogTests : IDisposable
{
    private readonly string _testDbPath;

    public WriteAheadLogTests()
    {
        _testDbPath = Path.Combine(Path.GetTempPath(), $"wal_test_{Guid.NewGuid():N}.db");
    }

    public void Dispose()
    {
        try { if (File.Exists(_testDbPath)) File.Delete(_testDbPath); } catch { }

        var directory = Path.GetDirectoryName(_testDbPath)!;
        var fileNameNoExt = Path.GetFileNameWithoutExtension(_testDbPath);
        foreach (var file in Directory.GetFiles(directory, $"{fileNameNoExt}*"))
        {
            try { File.Delete(file); } catch { }
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WAL_Replay_ShouldNotUndoCommittedWriteAfterRolledBackWriteToSamePage(bool replayAsynchronously)
    {
        using (var wal = new WriteAheadLog(_testDbPath, 4096, true))
        {
            var before = new Page(1, 4096, PageType.Data);
            before.WriteData(0, new byte[] { 1 });
            var beforeImage = before.Snapshot(includeUnusedTail: true);

            using (var uncommittedTransaction = wal.BeginTransaction(Guid.NewGuid(), flushOnCommit: false))
            {
                var uncommitted = new Page(1, 4096, PageType.Data);
                uncommitted.WriteData(0, new byte[] { 2 });
                wal.AppendPage(uncommitted, beforeImage);
                uncommittedTransaction.Rollback((_, _) => { });
            }

            var committed = new Page(1, 4096, PageType.Data);
            committed.WriteData(0, new byte[] { 3 });
            using (var transaction = wal.BeginTransaction(Guid.NewGuid(), flushOnCommit: false))
            {
                wal.AppendPage(committed, beforeImage);
                transaction.Commit();
            }
        }

        using var recoveryWal = new WriteAheadLog(_testDbPath, 4096, true);
        byte[]? recoveredPage = null;
        if (replayAsynchronously)
        {
            await recoveryWal.ReplayAsync((_, data) =>
            {
                recoveredPage = data.ToArray();
                return Task.CompletedTask;
            });
        }
        else
        {
            recoveryWal.Replay((_, data) => recoveredPage = data.ToArray());
        }

        await Assert.That(recoveredPage).IsNotNull();
        await Assert.That(recoveredPage![PageHeader.Size]).IsEqualTo((byte)3);
    }

    [Test]
    public async Task WAL_FailedCommitFlush_ShouldNotReplayCommittedAfterRollback()
    {
        using (var wal = new WriteAheadLog(_testDbPath, 4096, true))
        {
            var before = new Page(1, 4096, PageType.Data);
            before.WriteData(0, new byte[] { 1 });
            var beforeImage = before.Snapshot(includeUnusedTail: true);
            var changed = new Page(1, 4096, PageType.Data);
            changed.WriteData(0, new byte[] { 9 });

            using var transaction = wal.BeginTransaction(Guid.NewGuid());
            wal.AppendPage(changed, beforeImage);
            var injectFailure = true;
            wal.BeforeDiskFlushForTesting = () =>
            {
                if (!injectFailure) return;
                injectFailure = false;
                throw new IOException("Injected disk flush failure.");
            };

            await Assert.That(() => transaction.Commit())
                .Throws<IOException>();
            wal.BeforeDiskFlushForTesting = null;
            transaction.Rollback((_, _) => { });
            transaction.Commit();
        }

        using var recoveryWal = new WriteAheadLog(_testDbPath, 4096, true);
        byte[]? recoveredPage = null;
        await recoveryWal.ReplayAsync((_, data) =>
        {
            recoveredPage = data.ToArray();
            return Task.CompletedTask;
        });

        await Assert.That(recoveredPage).IsNotNull();
        await Assert.That(recoveredPage![PageHeader.Size]).IsEqualTo((byte)1);
    }

    [Test]
    public async Task WAL_FailedAsyncEncryptedCommitFlush_ShouldNotReplayCommittedAfterRollback()
    {
        var key = Enumerable.Range(1, 32).Select(value => (byte)value).ToArray();
        var databaseId = Enumerable.Range(17, 16).Select(value => (byte)value).ToArray();

        using (var codec = new AesGcmWalCodec(key, databaseId, nonceEpoch: 5))
        using (var wal = new WriteAheadLog(
                   _testDbPath,
                   4096,
                   enabled: true,
                   walFileNameFormat: null,
                   logger: null,
                   walCodec: codec))
        {
            var before = new Page(1, 4096, PageType.Data);
            before.WriteData(0, new byte[] { 1 });
            var changed = new Page(1, 4096, PageType.Data);
            changed.WriteData(0, new byte[] { 9 });

            using var transaction = wal.BeginTransaction(Guid.NewGuid());
            wal.AppendPage(changed, before.Snapshot(includeUnusedTail: true));
            var injectFailure = true;
            wal.BeforeDiskFlushForTesting = () =>
            {
                if (!injectFailure) return;
                injectFailure = false;
                throw new IOException("Injected disk flush failure.");
            };

            await Assert.That(async () => await transaction.CommitAsync())
                .Throws<IOException>();
            wal.BeforeDiskFlushForTesting = null;
            transaction.Rollback((_, _) => { });
            await transaction.CommitAsync();
        }

        using var recoveryCodec = new AesGcmWalCodec(key, databaseId, nonceEpoch: 5);
        using var recoveryWal = new WriteAheadLog(
            _testDbPath,
            4096,
            enabled: true,
            walFileNameFormat: null,
            logger: null,
            walCodec: recoveryCodec);
        byte[]? recoveredPage = null;
        await recoveryWal.ReplayAsync((_, data) =>
        {
            recoveredPage = data.ToArray();
            return Task.CompletedTask;
        });

        await Assert.That(recoveredPage).IsNotNull();
        await Assert.That(recoveredPage![PageHeader.Size]).IsEqualTo((byte)1);
    }

    [Test]
    public async Task WAL_FailedCommitAndCleanupFlush_ShouldReportUncertainOutcome()
    {
        using var wal = new WriteAheadLog(_testDbPath, 4096, true);
        var before = new Page(1, 4096, PageType.Data);
        before.WriteData(0, new byte[] { 1 });
        var changed = new Page(1, 4096, PageType.Data);
        changed.WriteData(0, new byte[] { 9 });

        using var transaction = wal.BeginTransaction(Guid.NewGuid());
        wal.AppendPage(changed, before.Snapshot(includeUnusedTail: true));
        wal.BeforeDiskFlushForTesting = () => throw new IOException("Injected persistent disk flush failure.");

        await Assert.That(() => transaction.Commit())
            .Throws<AggregateException>();
        await Assert.That(() => transaction.Rollback((_, _) => { }))
            .Throws<InvalidOperationException>();
        await Assert.That(() => transaction.Commit())
            .Throws<InvalidOperationException>();
        await Assert.That(() => wal.AppendPage(changed))
            .Throws<InvalidOperationException>();
        var dataFlushed = false;
        await Assert.That(async () => await wal.SynchronizeAsync((_, _) =>
        {
            dataFlushed = true;
            return Task.CompletedTask;
        }, truncateLog: true)).Throws<InvalidOperationException>();
        await Assert.That(dataFlushed).IsFalse();
    }

    [Test]
    public async Task WAL_Should_Record_And_Replay_Pages()
    {
        using var wal = new WriteAheadLog(_testDbPath, 4096, true);
        var page = new Page(1, 4096, PageType.Data);
        page.WriteData(0, new byte[] { 1, 2, 3 });

        wal.AppendPage(page);
        await Assert.That(wal.HasPendingEntries).IsTrue();

        var replayedPages = new Dictionary<uint, byte[]>();
        await wal.ReplayAsync((id, data) =>
        {
            replayedPages[id] = data.ToArray();
            return Task.CompletedTask;
        });

        await Assert.That(replayedPages.Count).IsEqualTo(1);
        // Page.ReadData(0, 1) reads from PageHeader.Size
        await Assert.That(replayedPages[1][PageHeader.Size]).IsEqualTo((byte)1);
    }

    [Test]
    public async Task WAL_Truncate_Should_Clear_Entries()
    {
        using var wal = new WriteAheadLog(_testDbPath, 4096, true);
        var page = new Page(1, 4096, PageType.Data);
        wal.AppendPage(page);

        wal.Truncate();
        await Assert.That(wal.HasPendingEntries).IsFalse();

        wal.AppendPage(page);
        await wal.TruncateAsync();
        await Assert.That(wal.HasPendingEntries).IsFalse();
    }

    [Test]
    public async Task WAL_Should_Coalesce_Deferred_Transaction_Page_Records()
    {
        using var wal = new WriteAheadLog(_testDbPath, 4096, true);
        var page = new Page(1, 4096, PageType.Data);

        using (var tx = wal.BeginTransaction(Guid.NewGuid(), flushOnCommit: false))
        {
            page.WriteData(0, new byte[] { 1 });
            wal.AppendPageDeferred(page, beforeImage: null);

            page.WriteData(1, new byte[] { 2 });
            wal.AppendPageDeferred(page, beforeImage: null);

            tx.Commit();
        }

        var replayedPages = new List<byte[]>();
        await wal.ReplayAsync((_, data) =>
        {
            replayedPages.Add(data.ToArray());
            return Task.CompletedTask;
        });

        await Assert.That(replayedPages.Count).IsEqualTo(1);
        await Assert.That(replayedPages[0][PageHeader.Size]).IsEqualTo((byte)1);
        await Assert.That(replayedPages[0][PageHeader.Size + 1]).IsEqualTo((byte)2);
    }

    [Test]
    public async Task WAL_AsyncTransaction_Should_Coalesce_Deferred_Transaction_Page_Records()
    {
        using var wal = new WriteAheadLog(_testDbPath, 4096, true);
        var page = new Page(1, 4096, PageType.Data);

        var transactionId = Guid.NewGuid();
        await wal.WriteTransactionBeginAsync(transactionId);
        using (var tx = wal.EnterTransactionContext(transactionId, flushOnCommit: false))
        {
            page.WriteData(0, new byte[] { 1 });
            wal.AppendPageDeferred(page, beforeImage: null);

            page.WriteData(1, new byte[] { 2 });
            wal.AppendPageDeferred(page, beforeImage: null);

            await tx.CommitAsync();
        }

        var replayedPages = new List<byte[]>();
        await wal.ReplayAsync((_, data) =>
        {
            replayedPages.Add(data.ToArray());
            return Task.CompletedTask;
        });

        await Assert.That(replayedPages.Count).IsEqualTo(1);
        await Assert.That(replayedPages[0][PageHeader.Size]).IsEqualTo((byte)1);
        await Assert.That(replayedPages[0][PageHeader.Size + 1]).IsEqualTo((byte)2);
    }

    [Test]
    public async Task WAL_TransactionScope_ShouldNotHoldMutexForEntireLifetime()
    {
        using var wal = new WriteAheadLog(_testDbPath, 4096, true);
        using var tx = wal.BeginTransaction(Guid.NewGuid(), flushOnCommit: false);

        var page = new Page(2, 4096, PageType.Data);
        page.WriteData(0, new byte[] { 2 });

        using var appendStarted = new ManualResetEventSlim();
        Task appendTask;
        using (ExecutionContext.SuppressFlow())
        {
            appendTask = Task.Factory.StartNew(
                () =>
                {
                    appendStarted.Set();
                    wal.AppendPage(page);
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
        }

        await Assert.That(appendStarted.Wait(TimeSpan.FromSeconds(1))).IsTrue();
        var completed = await Task.WhenAny(appendTask, Task.Delay(TimeSpan.FromSeconds(1))) == appendTask;
        await Assert.That(completed).IsTrue();
        await appendTask;

        tx.Commit();
    }

    [Test]
    public async Task PageManager_FlushDirtyPages_ShouldSkipUncommittedDeferredWalPage()
    {
        uint pageId;

        using (var stream = new DiskStream(_testDbPath))
        using (var pageManager = new PageManager(stream, 4096))
        using (var wal = new WriteAheadLog(_testDbPath, 4096, true))
        {
            pageManager.RegisterWAL(
                (page, beforeImage) => wal.AppendPage(page, beforeImage),
                lsn => wal.FlushToLSN(lsn),
                () => wal.RequiresBeforeImage);
            pageManager.RegisterDeferredWAL((page, beforeImage) => wal.AppendPageDeferred(page, beforeImage));
            wal.DeferredTransactionPageLogged = pageManager.MarkDeferredWalPageLogged;

            var page = pageManager.NewPage(PageType.Data);
            pageId = page.PageID;
            page.WriteData(0, new byte[] { 1 });
            pageManager.SavePage(page, forceFlush: true);

            using (wal.BeginTransaction(Guid.NewGuid(), flushOnCommit: false))
            {
                var beforeImage = pageManager.CaptureBeforeImageForWal(page);
                page.WriteData(0, new byte[] { 9 });
                pageManager.SavePageDeferred(page, beforeImage);

                pageManager.FlushDirtyPages();
            }
        }

        using var readStream = new DiskStream(_testDbPath);
        using var readManager = new PageManager(readStream, 4096);
        var readPage = readManager.GetPage(pageId, useCache: false);

        await Assert.That(readPage.Buffer[PageHeader.Size]).IsEqualTo((byte)1);
    }
}
