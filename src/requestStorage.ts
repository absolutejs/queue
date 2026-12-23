/** Read from the primary. In a single transaction, compare the exact prior
 * record, reserve any new tenant approval ID, and enforce the clock deadline. */
export type ApprovedRequestStorage = {
	durable: true;
	read(tenant: string, reference: string): Promise<string | null>;
	commit(input: {
		tenant: string;
		reference: string;
		before: string | null;
		after: string;
		approvalId?: string;
		deadline?: number;
	}): Promise<boolean>;
};
export const approvedRequestMigration = `
CREATE TABLE IF NOT EXISTS absolute_approved_requests (
 tenant text NOT NULL,reference text NOT NULL,body text NOT NULL,
 PRIMARY KEY(tenant,reference));
CREATE TABLE IF NOT EXISTS absolute_request_approvals(
 tenant text NOT NULL,approval_id text NOT NULL,reference text NOT NULL,
 PRIMARY KEY(tenant,approval_id));
`;
type Tx = {
	query(
		sql: string,
		args: string[]
	): Promise<readonly Record<string, unknown>[]>;
};
export function createPostgresApprovedRequestStorage({
	transaction
}: {
	transaction: <R>(run: (tx: Tx) => Promise<R>) => Promise<R>;
}): ApprovedRequestStorage {
	const get = async (tx: Tx, t: string, r: string) => {
		const [row] = await tx.query(
			'SELECT body FROM absolute_approved_requests WHERE tenant=$1 AND reference=$2',
			[t, r]
		);
		if (!row) return null;
		if (typeof row.body !== 'string')
			throw Error('Invalid approved request');
		return row.body;
	};
	return {
		durable: true,
		read: (t, r) => transaction((tx) => get(tx, t, r)),
		async commit({
			tenant,
			reference,
			before,
			after,
			approvalId,
			deadline
		}) {
			return transaction(async (tx) => {
				const args = [
					tenant,
					reference,
					after,
					String(deadline ?? Number.MAX_SAFE_INTEGER)
				];
				const timely =
					'clock_timestamp() < to_timestamp($4::double precision/1000)';
				const rows =
					before === null
						? await tx.query(
								'INSERT INTO absolute_approved_requests(tenant,reference,body) SELECT $1,$2,$3 WHERE ' +
									timely +
									' ON CONFLICT DO NOTHING RETURNING reference',
								args
							)
						: await tx.query(
								'UPDATE absolute_approved_requests SET body=$3 WHERE tenant=$1 AND reference=$2 AND ' +
									timely +
									' AND body=$5 RETURNING reference',
								[...args, before]
							);
				if (rows.length !== 1) return false;
				if (approvalId) {
					const claims = await tx.query(
						'INSERT INTO absolute_request_approvals(tenant,approval_id,reference) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING RETURNING reference',
						[tenant, approvalId, reference]
					);
					if (claims.length !== 1)
						throw Error('Approval already used');
				}
				return true;
			});
		}
	};
}
