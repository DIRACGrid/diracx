"""SQL database operations for sandbox ownership, metadata, and job mappings."""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import (
    and_,
    delete,
    exists,
    insert,
    literal,
    select,
    update,
)
from sqlalchemy.exc import IntegrityError, NoResultFound

from diracx.core.exceptions import (
    SandboxAlreadyAssignedError,
    SandboxAlreadyInsertedError,
    SandboxNotFoundError,
)
from diracx.core.models import SandboxInfo, SandboxType, UserInfo
from diracx.db.sql.utils import execute_in_chunks, fetch_in_chunks
from diracx.db.sql.utils.base import BaseSQLDB
from diracx.db.sql.utils.functions import substract_date, utcnow

from .schema import Base as SandboxMetadataDBBase
from .schema import SandBoxes, SBEntityMapping, SBOwners

logger = logging.getLogger(__name__)


class SandboxMetadataDB(BaseSQLDB):
    """Database operations for sandbox metadata.

    Attributes:
        metadata: SQLAlchemy metadata containing the sandbox tables.
    """

    metadata = SandboxMetadataDBBase.metadata

    async def get_owner_id(self, user: UserInfo) -> int | None:
        """Get the database identifier for a user who owns sandboxes.

        Args:
            user: User whose owner record should be looked up.

        Returns:
            Owner identifier, or ``None`` if no matching record exists.
        """
        stmt = select(SBOwners.OwnerID).where(
            SBOwners.Owner == user.preferred_username,
            SBOwners.OwnerGroup == user.dirac_group,
            SBOwners.VO == user.vo,
        )
        return (await self.conn.execute(stmt)).scalar_one_or_none()

    async def get_sandbox_owner_id(self, pfn: str, se_name: str) -> int | None:
        """Get the owner identifier for a sandbox.

        Args:
            pfn: Physical file name of the sandbox.
            se_name: Storage element containing the sandbox.

        Returns:
            Owner identifier, or ``None`` if no matching sandbox exists.
        """
        stmt = select(SBOwners.OwnerID).where(
            SBOwners.OwnerID == SandBoxes.OwnerId,
            SandBoxes.SEName == se_name,
            SandBoxes.SEPFN == pfn,
        )
        return (await self.conn.execute(stmt)).scalar_one_or_none()

    async def insert_owner(self, user: UserInfo) -> int:
        """Insert an owner record for a user, or return the existing ID on race.

        Args:
            user: User whose ownership record should be inserted.

        Returns:
            Database identifier assigned to the owner.
        """
        stmt = insert(SBOwners).values(
            Owner=user.preferred_username,
            OwnerGroup=user.dirac_group,
            VO=user.vo,
        )
        try:
            result = await self.conn.execute(stmt)
            return result.lastrowid
        except IntegrityError:
            owner_id = await self.get_owner_id(user)
            if owner_id is None:
                raise
            return owner_id

    @staticmethod
    def get_pfn(bucket_name: str, user: UserInfo, sandbox_info: SandboxInfo) -> str:
        """Build a user-namespaced, content-addressed sandbox PFN.

        Args:
            bucket_name: S3 bucket containing the sandbox.
            user: User whose namespace is used in the PFN.
            sandbox_info: Checksum, algorithm, and format of the sandbox.

        Returns:
            PFN composed from the bucket, user namespace, checksum, and format.
        """
        parts = [
            "S3",
            bucket_name,
            user.vo,
            user.dirac_group,
            user.preferred_username,
            f"{sandbox_info.checksum_algorithm}:{sandbox_info.checksum}.{sandbox_info.format}",
        ]
        return "/" + "/".join(parts)

    async def insert_sandbox(
        self, owner_id: int, se_name: str, pfn: str, size: int
    ) -> None:
        """Add a sandbox record to the metadata database.

        Args:
            owner_id: Database identifier of the sandbox owner.
            se_name: Storage element containing the sandbox.
            pfn: Physical file name of the sandbox.
            size: Sandbox size in bytes.

        Raises:
            SandboxAlreadyInsertedError: If the sandbox record already exists.
        """
        stmt = insert(SandBoxes).values(
            OwnerId=owner_id,
            SEName=se_name,
            SEPFN=pfn,
            Bytes=size,
            RegistrationTime=utcnow(),
            LastAccessTime=utcnow(),
        )
        try:
            await self.conn.execute(stmt)
        except IntegrityError as e:
            raise SandboxAlreadyInsertedError(pfn, se_name) from e

    async def update_sandbox_last_access_time(self, se_name: str, pfn: str) -> None:
        """Set a sandbox's last-access time to the current time.

        Args:
            se_name: Storage element containing the sandbox.
            pfn: Physical file name of the sandbox.

        Raises:
            SandboxNotFoundError: If no matching sandbox exists.
            NotImplementedError: If more than one record is updated.
        """
        stmt = (
            update(SandBoxes)
            .where(SandBoxes.SEName == se_name, SandBoxes.SEPFN == pfn)
            .values(LastAccessTime=utcnow())
        )
        result = await self.conn.execute(stmt)
        if result.rowcount == 0:
            # If the update didn't affect any row, the sandbox doesn't exist
            raise SandboxNotFoundError(pfn, se_name)
        elif result.rowcount != 1:
            raise NotImplementedError(
                "More than one sandbox was updated. This should not happen."
            )

    async def sandbox_is_assigned(self, pfn: str, se_name: str) -> bool | None:
        """Check whether a sandbox exists and has been assigned.

        Args:
            pfn: Physical file name of the sandbox.
            se_name: Storage element containing the sandbox.

        Returns:
            Whether the sandbox is assigned.

        Raises:
            SandboxNotFoundError: If the sandbox does not exist.
        """
        stmt = select(SandBoxes.Assigned).where(
            SandBoxes.SEName == se_name, SandBoxes.SEPFN == pfn
        )
        result = await self.conn.execute(stmt)
        try:
            is_assigned = result.scalar_one()
        except NoResultFound as e:
            raise SandboxNotFoundError(pfn, se_name) from e

        return is_assigned

    @staticmethod
    def jobid_to_entity_id(job_id: int) -> str:
        """Format a job identifier as a sandbox-mapping entity ID.

        Args:
            job_id: Identifier of the job.

        Returns:
            Entity ID in the form ``Job:<job_id>``.
        """
        return f"Job:{job_id}"

    async def get_sandbox_assigned_to_job(
        self, job_id: int, sb_type: SandboxType
    ) -> list[Any]:
        """Get the sandbox PFNs assigned to a job for a sandbox type.

        Args:
            job_id: Identifier of the job.
            sb_type: Type of sandbox to retrieve.

        Returns:
            A list of the matching sandbox PFNs, empty if there are none.
        """
        entity_id = self.jobid_to_entity_id(job_id)
        stmt = (
            select(SandBoxes.SEPFN)
            .where(SandBoxes.SBId == SBEntityMapping.SBId)
            .where(
                SBEntityMapping.EntityId == entity_id,
                SBEntityMapping.Type == sb_type,
            )
            .order_by(SandBoxes.SBId)
        )
        result = await self.conn.execute(stmt)
        return list(result.scalars().all())

    async def assign_sandbox_to_jobs(
        self,
        jobs_ids: list[int],
        pfn: str,
        sb_type: SandboxType,
        se_name: str,
    ) -> None:
        """Associate a sandbox with multiple jobs.

        Args:
            jobs_ids: Job identifiers to associate with the sandbox.
            pfn: Physical file name of the sandbox.
            sb_type: Type of sandbox being assigned.
            se_name: Storage element containing the sandbox.

        Raises:
            SandboxAlreadyAssignedError: If an association already exists.
            SandboxNotFoundError: If the sandbox does not exist.
        """
        for job_id in jobs_ids:
            # Define the entity id as 'Entity:entity_id' due to the DB definition:
            entity_id = self.jobid_to_entity_id(job_id)
            select_sb_id = select(
                SandBoxes.SBId,
                literal(entity_id).label("EntityId"),
                literal(sb_type).label("Type"),
            ).where(
                SandBoxes.SEName == se_name,
                SandBoxes.SEPFN == pfn,
            )
            stmt = insert(SBEntityMapping).from_select(
                ["SBId", "EntityId", "Type"], select_sb_id
            )
            try:
                await self.conn.execute(stmt)
            except IntegrityError as e:
                raise SandboxAlreadyAssignedError(pfn, se_name) from e

            stmt = update(SandBoxes).where(SandBoxes.SEPFN == pfn).values(Assigned=True)
            result = await self.conn.execute(stmt)
            if result.rowcount == 0:
                # If the update didn't affect any row, the sandbox doesn't exist
                # It means the previous insert didn't have any effect
                raise SandboxNotFoundError(pfn, se_name)

            assert result.rowcount == 1

    async def unassign_sandboxes_to_jobs(self, jobs_ids: list[int]) -> None:
        """Remove sandbox associations for the specified jobs.

        A sandbox is marked unassigned when no job mappings remain.

        Args:
            jobs_ids: Job identifiers whose sandbox mappings should be removed.
        """
        for job_id in jobs_ids:
            entity_id = self.jobid_to_entity_id(job_id)
            sb_sel_stmt = select(SandBoxes.SBId)
            sb_sel_stmt = sb_sel_stmt.join(
                SBEntityMapping, SBEntityMapping.SBId == SandBoxes.SBId
            )
            sb_sel_stmt = sb_sel_stmt.where(SBEntityMapping.EntityId == entity_id)

            result = await self.conn.execute(sb_sel_stmt)
            sb_ids = [row.SBId for row in result]

            del_stmt = delete(SBEntityMapping).where(
                SBEntityMapping.EntityId == entity_id
            )
            await self.conn.execute(del_stmt)

            remaining_sb_ids = await fetch_in_chunks(
                self.conn,
                lambda chunk: select(SBEntityMapping.SBId).where(
                    SBEntityMapping.SBId.in_(chunk)
                ),
                sb_ids,
            )
            if not remaining_sb_ids:
                await execute_in_chunks(
                    self.conn,
                    lambda chunk: (
                        update(SandBoxes)
                        .where(SandBoxes.SBId.in_(chunk))
                        .values(Assigned=False)
                    ),
                    sb_ids,
                )

    async def select_sandboxes_for_deletion(
        self,
        *,
        se_name: str,
        batch_size: int = 500,
        cursor: int = 0,
    ) -> tuple[list[int], list[str], int]:
        """Select a batch of sandboxes eligible for deletion.

        Uses cursor-based pagination (SBId > cursor) and runs two queries:
        - Orphaned: assigned but no entity mapping (NOT EXISTS)
        - Unassigned: not assigned and older than 15 days

        No row locking is used — the caller is responsible for crash safety
        by deleting from S3 before removing DB rows.

        Args:
            se_name: Storage element name to filter on.
            batch_size: Maximum number of sandboxes to select.
            cursor: Only consider sandboxes with SBId > cursor.

        Returns:
            Tuple of (sb_ids, pfns, new_cursor) for the selected sandboxes.
            new_cursor is the maximum SBId seen, to pass as cursor next time.

        """
        s3_condition = and_(
            SandBoxes.SEName == se_name,
            SandBoxes.SEPFN.like("/S3/%"),
        )

        conditions = [
            # Orphaned: assigned but no longer mapped to any entity
            and_(
                SandBoxes.SBId > cursor,
                SandBoxes.Assigned,
                ~exists().where(SBEntityMapping.SBId == SandBoxes.SBId),
                s3_condition,
            ),
            # Unassigned: never assigned and older than 15 days (sargable)
            and_(
                SandBoxes.SBId > cursor,
                ~SandBoxes.Assigned,
                SandBoxes.LastAccessTime < substract_date(days=15),
                s3_condition,
            ),
        ]

        sb_ids: list[int] = []
        pfns: list[str] = []
        for condition in conditions:
            remaining = batch_size - len(sb_ids)
            if remaining <= 0:
                break
            stmt = (
                select(SandBoxes.SBId, SandBoxes.SEPFN)
                .where(condition)
                .order_by(SandBoxes.SBId)
                .limit(remaining)
            )
            result = await self.conn.execute(stmt)
            for row in result:
                sb_ids.append(row.SBId)
                pfns.append(row.SEPFN)

        if not sb_ids:
            return [], [], cursor

        new_cursor = max(sb_ids)
        return sb_ids, pfns, new_cursor

    async def delete_sandboxes(self, sb_ids: list[int]) -> int:
        """Delete sandboxes by their IDs.

        Not split into chunks: the caller passes at most
        ``clean_delete_chunk_size`` IDs, which is capped at ``IN_CHUNK_SIZE``.

        Args:
            sb_ids: List of sandbox IDs to delete.

        Returns:
            Number of rows deleted.

        """
        if not sb_ids:
            return 0

        delete_stmt = delete(SandBoxes).where(SandBoxes.SBId.in_(sb_ids))
        result = await self.conn.execute(delete_stmt)
        logger.debug("Deleted %d expired/unassigned sandboxes", result.rowcount)
        return result.rowcount