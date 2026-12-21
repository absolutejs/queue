import { defineTask } from '@absolutejs/compute';
export default defineTask(import.meta.url, ({ size }: { size: number }) =>
	'x'.repeat(size)
);
