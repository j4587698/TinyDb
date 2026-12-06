using System.Collections;
using TinyDb.Bson;
using TinyDb.Index;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace TinyDb.Tests.Regression;

public class IndexMutationCancellationTests
{
    [Test]
    public async Task Update_CancelledBetweenIndexes_ShouldRestoreAppliedKeys()
    {
        using var first = new BTreeIndex("first", new[] { "a" }, false);
        using var second = new BTreeIndex("second", new[] { "b" }, false);
        using var cancellation = new CancellationTokenSource();
        var id = new BsonInt32(1);
        var oldDoc = new BsonDocument().Set("a", 10).Set("b", 20);
        var newDoc = new BsonDocument().Set("a", 11).Set("b", 21);
        IndexMutationCoordinator.InsertDocument(new[] { first, second }, oldDoc, id);
        var indexes = new CancelBetweenIndexes(first, second, cancellation);

        await Assert.That(async () => await IndexMutationCoordinator.UpdateDocumentAsync(
            indexes, oldDoc, newDoc, id, cancellation.Token)).Throws<OperationCanceledException>();

        await Assert.That(first.FindExact(IndexKey.Create(new BsonInt32(10)))).IsEqualTo(id);
        await Assert.That(first.FindExact(IndexKey.Create(new BsonInt32(11)))).IsNull();
        await Assert.That(second.FindExact(IndexKey.Create(new BsonInt32(20)))).IsEqualTo(id);
    }

    [Test]
    public async Task Insert_CancelledBetweenIndexes_ShouldRemoveAppliedKeys()
    {
        using var first = new BTreeIndex("first", new[] { "a" }, false);
        using var second = new BTreeIndex("second", new[] { "b" }, false);
        using var cancellation = new CancellationTokenSource();
        var id = new BsonInt32(1);
        var document = new BsonDocument().Set("a", 10).Set("b", 20);
        var indexes = new CancelBetweenIndexes(first, second, cancellation);

        await Assert.That(async () => await IndexMutationCoordinator.InsertDocumentAsync(
            indexes, document, id, cancellation.Token)).Throws<OperationCanceledException>();

        await Assert.That(first.FindExact(IndexKey.Create(new BsonInt32(10)))).IsNull();
        await Assert.That(second.FindExact(IndexKey.Create(new BsonInt32(20)))).IsNull();
    }

    private sealed class CancelBetweenIndexes(
        BTreeIndex first, BTreeIndex second, CancellationTokenSource cancellation) : IReadOnlyCollection<BTreeIndex>
    {
        public int Count => 2;

        public IEnumerator<BTreeIndex> GetEnumerator()
        {
            yield return first;
            cancellation.Cancel();
            yield return second;
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}
