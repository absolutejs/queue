import { parse } from '@babel/parser';
import type { NodePath } from '@babel/traverse';
// Babel exposes its visitor as a CommonJS default in the packed Bun build.
const {
	default: traverse
}: typeof import('@babel/traverse') = require('@babel/traverse');

// Only follow immutable, same-file bindings. Never evaluate application code.
function unwrap(path: NodePath, options = false): NodePath {
	for (let depth = 0; depth < 16; depth++) {
		if (
			path.isTSAsExpression() ||
			path.isTSSatisfiesExpression() ||
			path.isTSNonNullExpression() ||
			path.isTSTypeAssertion()
		) {
			path = path.get('expression') as NodePath;
			continue;
		}
		if (!path.isIdentifier()) break;
		const binding = path.scope.getBinding(path.node.name);
		if (
			!binding?.constant ||
			binding.kind !== 'const' ||
			!binding.path.isVariableDeclarator() ||
			!binding.path.get('id').isIdentifier() ||
			(options && binding.references !== 1)
		)
			break;
		const init = binding.path.get('init');
		if (!init.isExpression()) break;
		path = init;
	}
	return path;
}
function imported(input: NodePath) {
	let path = unwrap(input);
	let member: string | undefined;
	if (path.isMemberExpression() && !path.node.computed) {
		const key = path.get('property');
		if (!key.isIdentifier()) return;
		member = key.node.name;
		path = path.get('object');
	}
	if (!path.isIdentifier()) return;
	const spec = path.scope.getBinding(path.node.name)?.path;
	if (
		!spec ||
		!spec.parentPath?.isImportDeclaration() ||
		spec.parentPath.node.importKind === 'type'
	)
		return;
	const from = spec.parentPath.node.source.value;
	if (member && spec.isImportNamespaceSpecifier())
		return { from, name: member };
	if (member || !spec.isImportSpecifier() || spec.node.importKind === 'type')
		return;
	const key = spec.node.imported;
	return { from, name: key.type === 'Identifier' ? key.name : key.value };
}
const unknown = Symbol('unknown');
const absent = Symbol('absent');
type Field = NodePath | typeof unknown | typeof absent;
function field(options: NodePath | undefined, key: string): Field {
	if (!options?.isObjectExpression()) return unknown;
	for (const prop of options.get('properties').reverse()) {
		if (prop.node.type === 'SpreadElement' || prop.node.computed)
			return unknown;
		const k = prop.node.key;
		if (
			(k.type === 'Identifier'
				? k.name
				: k.type === 'StringLiteral'
					? k.value
					: null) !== key
		)
			continue;
		return prop.isObjectProperty() ? unwrap(prop.get('value')) : unknown;
	}
	return absent;
}
function literal(path: Field) {
	if (typeof path === 'symbol') return path;
	if (
		path.isBooleanLiteral() ||
		path.isNumericLiteral() ||
		path.isStringLiteral()
	)
		return path.node.value;
	if (path.isNullLiteral()) return null;
	if (path.isUnaryExpression({ operator: '-' })) {
		const arg = path.get('argument');
		if (arg.isNumericLiteral()) return -arg.node.value;
	}
	return unknown;
}
function store(path: Field) {
	if (typeof path === 'symbol') return path;
	if (path.isNullLiteral()) return absent;
	if (path.isCallExpression()) return imported(path.get('callee')) ?? unknown;
	return unknown;
}
const queuePackage = '@absolutejs/queue';
type Call = {
	offset: number;
	line: number;
	api: string;
	concurrency: ReturnType<typeof literal>;
	runWorker: ReturnType<typeof literal>;
	store: ReturnType<typeof store>;
};
function inspectSource(
	file: string,
	code: string,
	onCall: (call: Call) => void
) {
	const ast = parse(code, {
		sourceType: 'unambiguous',
		plugins: [
			'typescript',
			'decorators-legacy',
			...(/\.[cm]?ts$/.test(file) ? [] : ['jsx' as const])
		]
	});
	traverse(ast, {
		CallExpression(path) {
			const fn = imported(path.get('callee'));
			if (
				fn?.from !== queuePackage ||
				!['queue', 'createQueueWorker', 'runQueueWorker'].includes(
					fn.name
				)
			)
				return;
			const first = path.get('arguments')[0];
			const options = first && unwrap(first, true);
			onCall({
				offset: path.node.start!,
				line: path.node.loc!.start.line,
				api: fn.name,
				concurrency: literal(field(options, 'concurrency')),
				runWorker: literal(field(options, 'runWorker')),
				store: first ? store(field(options, 'store')) : absent
			});
		}
	});
}
export { absent, unknown, queuePackage, inspectSource, type Call };
