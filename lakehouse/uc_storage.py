"""Delta destinations: local paths for tests, managed UC tables for cloud runs."""
import re


def identifier(value):
    if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*', value):
        raise ValueError('Expected a safe catalog.schema.table identifier')
    return value


class DeltaStorage:
    def __init__(self, spark, root, managed=False):
        self.spark, self.root, self.managed = spark, root, managed
        if managed:
            identifier(root)

    def name(self, suffix):
        if not re.fullmatch('[a-z_]+', suffix):
            raise ValueError('Invalid dataset suffix')
        return self.root + ('_' if self.managed else '/') + suffix

    def exists(self, name):
        from delta.tables import DeltaTable
        return self.spark.catalog.tableExists(name) if self.managed else DeltaTable.isDeltaTable(self.spark, name)

    def delta(self, name):
        from delta.tables import DeltaTable
        return DeltaTable.forName(self.spark, name) if self.managed else DeltaTable.forPath(self.spark, name)

    def read(self, name):
        return self.spark.table(name) if self.managed else self.spark.read.format('delta').load(name)

    def save(self, frame, name):
        writer = frame.write.format('delta').mode('error')
        if self.managed:
            writer.saveAsTable(name)
        else:
            writer.save(name)
