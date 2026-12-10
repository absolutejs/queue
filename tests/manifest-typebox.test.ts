import { describe, expect, it } from 'bun:test';
import { Type } from 'typebox';
import { manifest } from '../src/manifest';

describe('manifest schemas use typebox 1.x', () => {
	it('builds settings with typebox 1.x', () => {
		expect(Type.IsObject(manifest.settings)).toBe(true);
	});

	it('builds every tool input with typebox 1.x', () => {
		const tools = manifest.tools ?? {};
		expect(Object.keys(tools).length).toBeGreaterThan(0);
		for (const [name, tool] of Object.entries(tools)) {
			expect({
				name,
				typebox: Type.IsObject(tool.input) || Type.IsUnion(tool.input)
			}).toEqual({ name, typebox: true });
		}
	});
});
