import {
	absent,
	unknown,
	visitCalls,
	type ImportedCall,
	type Factory
} from '@absolutejs/doctor/source';

const queuePackage = '@absolutejs/queue';
type Call = {
	offset: number;
	line: number;
	api: string;
	concurrency: ReturnType<ImportedCall['literal']>;
	runWorker: ReturnType<ImportedCall['literal']>;
	store: Factory;
};

function queueCall(call: ImportedCall): Call | undefined {
	if (
		call.from !== queuePackage ||
		!['queue', 'createQueueWorker', 'runQueueWorker'].includes(call.name)
	)
		return;
	return {
		offset: call.offset,
		line: call.line,
		api: call.name,
		concurrency: call.literal('concurrency'),
		runWorker: call.literal('runWorker'),
		store: call.factory('store')
	};
}
function inspectSource(
	file: string,
	code: string,
	onCall: (call: Call) => void
) {
	visitCalls(file, code, (call) => {
		const result = queueCall(call);
		if (result) onCall(result);
	});
}
export { absent, unknown, queuePackage, inspectSource, queueCall, type Call };
