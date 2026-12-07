"""Compatibility exports; definitions are owned by the plugin SDK."""

from LiuXin_alpha_plugins.api.storage.identifiers import BackupPolicyID as BackupPolicyID
from LiuXin_alpha_plugins.api.storage.identifiers import CompositeDigitalAssetID as CompositeDigitalAssetID
from LiuXin_alpha_plugins.api.storage.identifiers import DigitalAssetDerivationID as DigitalAssetDerivationID
from LiuXin_alpha_plugins.api.storage.identifiers import DigitalAssetID as DigitalAssetID
from LiuXin_alpha_plugins.api.storage.identifiers import ItemID as ItemID
from typing import NewType as NewType
from LiuXin_alpha_plugins.api.storage.identifiers import ReplicaID as ReplicaID
from LiuXin_alpha_plugins.api.storage.identifiers import ReplicationPolicyID as ReplicationPolicyID

__all__ = [
    "BackupPolicyID",
    "DigitalAssetDerivationID",
    "CompositeDigitalAssetID",
    "DigitalAssetID",
    "ItemID",
    "ReplicationPolicyID",
    "ReplicaID",
]
