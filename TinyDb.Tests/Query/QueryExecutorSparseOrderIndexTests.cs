using System;
using System.IO;
using System.Linq;
using TinyDb.Bson;
using TinyDb.Core;
using TinyDb.Query;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace TinyDb.Tests.Query;

public sealed class QueryExecutorSparseOrderIndexTests : IDisposable
{
    private readonly string _dbPath;
    private readonly TinyDbEngine _engine;
    private readonly QueryExecutor _executor;

    public QueryExecutorSparseOrderIndexTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"sparse_order_{Guid.NewGuid():N}.db");
        _engine = new TinyDbEngine(_dbPath, new TinyDbOptions { EnableJournaling = false });
        _executor = new QueryExecutor(_engine);
    }

    public void Dispose()
    {
        _engine.Dispose();
        try { if (File.Exists(_dbPath)) File.Delete(_dbPath); } catch { }
    }

    [Test]
    public async Task Execute_SparseCompositePrefix_ShouldIncludeDocumentsMissingOtherFields()
    {
        var collection = _engine.GetBsonCollection("docs");
        collection.Insert(new BsonDocument().Set("_id", 1).Set("a", 1));
        collection.Insert(new BsonDocument().Set("_id", 2).Set("a", 1).Set("b", 2));
        _engine.GetIndexManager("docs").CreateIndex("idx_ab_sparse", new[] { "a", "b" }, sparse: true);

        var predicate = new BinaryExpression(System.Linq.Expressions.ExpressionType.Equal,
            new MemberExpression("a"), new ConstantExpression(1));
        var ids = _executor.Execute<BsonDocument>("docs", predicate).Select(doc => doc["_id"].ToInt32(null)).Order().ToArray();

        await Assert.That(ids.SequenceEqual(new[] { 1, 2 })).IsTrue();
    }

    [Test]
    public async Task Execute_SparseIndexNullEquality_ShouldIncludeMissingFields()
    {
        var collection = _engine.GetBsonCollection("docs");
        collection.Insert(new BsonDocument().Set("_id", 1));
        collection.Insert(new BsonDocument().Set("_id", 2).Set("a", BsonNull.Value));
        collection.Insert(new BsonDocument().Set("_id", 3).Set("a", 1));
        _engine.GetIndexManager("docs").CreateIndex("idx_a_sparse", new[] { "a" }, sparse: true);

        var predicate = new BinaryExpression(System.Linq.Expressions.ExpressionType.Equal,
            new MemberExpression("a"), new ConstantExpression(null));
        var ids = _executor.Execute<BsonDocument>("docs", predicate).Select(doc => doc["_id"].ToInt32(null)).Order().ToArray();

        await Assert.That(ids.SequenceEqual(new[] { 1, 2 })).IsTrue();
    }

    [Test]
    [Arguments(System.Linq.Expressions.ExpressionType.LessThan)]
    [Arguments(System.Linq.Expressions.ExpressionType.NotEqual)]
    public async Task Execute_SparseIndexComparisonMatchingNull_ShouldIncludeMissingFields(System.Linq.Expressions.ExpressionType comparison)
    {
        var collection = _engine.GetBsonCollection("docs");
        collection.Insert(new BsonDocument().Set("_id", 1));
        collection.Insert(new BsonDocument().Set("_id", 2).Set("a", BsonNull.Value));
        collection.Insert(new BsonDocument().Set("_id", 3).Set("a", 1));
        _engine.GetIndexManager("docs").CreateIndex("idx_a_sparse", new[] { "a" }, sparse: true);

        var predicate = new BinaryExpression(comparison, new MemberExpression("a"), new ConstantExpression(1));
        var ids = _executor.Execute<BsonDocument>("docs", predicate).Select(doc => doc["_id"].ToInt32(null)).Order().ToArray();

        await Assert.That(ids.SequenceEqual(new[] { 1, 2 })).IsTrue();
    }

    [Test]
    public async Task Execute_SparseCompositeFullEquality_ShouldReturnMatchingDocument()
    {
        var collection = _engine.GetBsonCollection("docs");
        collection.Insert(new BsonDocument().Set("_id", 1).Set("a", 1));
        collection.Insert(new BsonDocument().Set("_id", 2).Set("a", 1).Set("b", 2));
        _engine.GetIndexManager("docs").CreateIndex("idx_ab_sparse", new[] { "a", "b" }, sparse: true);

        var predicate = new BinaryExpression(System.Linq.Expressions.ExpressionType.AndAlso,
            new BinaryExpression(System.Linq.Expressions.ExpressionType.Equal, new MemberExpression("a"), new ConstantExpression(1)),
            new BinaryExpression(System.Linq.Expressions.ExpressionType.Equal, new MemberExpression("b"), new ConstantExpression(2)));
        var ids = _executor.Execute<BsonDocument>("docs", predicate).Select(doc => doc["_id"].ToInt32(null)).ToArray();

        await Assert.That(ids.SequenceEqual(new[] { 2 })).IsTrue();
    }

    [Test]
    public async Task ExecuteShaped_OrderBy_ShouldNotUseSparseIndex()
    {
        var collection = _engine.GetBsonCollection("docs");
        _engine.GetIndexManager("docs").CreateIndex("idx_score_sparse", new[] { "Score" }, unique: false, sparse: true);

        collection.Insert(new BsonDocument().Set("_id", 1).Set("Name", "missing"));
        collection.Insert(new BsonDocument().Set("_id", 2).Set("Score", 10));
        collection.Insert(new BsonDocument().Set("_id", 3).Set("Score", 20));

        var shape = new QueryShape<BsonDocument>
        {
            Sort = new[] { new QuerySortField("Score", typeof(int), descending: false) },
            Take = 10
        };

        var results = _executor.ExecuteShaped("docs", shape, out _).ToList();
        var ids = results.Select(doc => doc["_id"].ToInt32(null)).ToList();

        await Assert.That(ids.Count).IsEqualTo(3);
        await Assert.That(ids.Contains(1)).IsTrue();
        await Assert.That(ids.Contains(2)).IsTrue();
        await Assert.That(ids.Contains(3)).IsTrue();
    }
}
