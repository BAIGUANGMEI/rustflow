import { useState } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import { expect, it } from 'vitest';
import { SchemaParamForm } from '../components/forms/SchemaParamForm';
import { I18nProvider } from '../i18n';

const schema = {
  type: 'object',
  required: ['enabled', 'label'],
  properties: {
    label: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    enabled: { type: 'boolean' },
    inherited: { type: ['boolean', 'null'] },
    priority: { anyOf: [{ type: 'string', enum: ['low', 'high'] }, { type: 'null' }] },
    amount: { type: ['integer', 'null'] },
    options: { anyOf: [{ type: 'object' }, { type: 'null' }] },
  },
};

function Editor() {
  const [params, setParams] = useState<Record<string, unknown>>({});
  const [errors, setErrors] = useState<string[]>([]);
  return (
    <I18nProvider>
      <SchemaParamForm schema={schema} value={params} onChange={setParams} onErrorsChange={setErrors} />
      <output data-testid="params">{JSON.stringify(params)}</output>
      <output data-testid="errors">{errors.join('|')}</output>
    </I18nProvider>
  );
}

function current() {
  return JSON.parse(screen.getByTestId('params').textContent!);
}

async function select(key: string, value: string) {
  fireEvent.keyDown(screen.getByRole('combobox', { name: key }), { key: 'ArrowDown' });
  fireEvent.click(await screen.findByRole('option', { name: value }));
}

it('distinguishes a missing required value from explicit null and false', async () => {
  render(<Editor />);
  expect(screen.getByTestId('errors')).toHaveTextContent('enabled: is required');
  expect(screen.getByTestId('errors')).toHaveTextContent('label: is required');
  await select('enabled', 'false');
  fireEvent.click(screen.getByRole('checkbox', { name: 'label: null' }));
  expect(current()).toEqual({ enabled: false, label: null });
  expect(screen.getByTestId('errors')).toBeEmptyDOMElement();
  expect(screen.getByRole('textbox', { name: 'label' })).toBeDisabled();
  fireEvent.click(screen.getByRole('button', { name: 'Raw JSON' }));
  expect(JSON.parse((screen.getByLabelText('Parameters JSON') as HTMLTextAreaElement).value)).toEqual(current());
});

it('keeps nullable booleans and enums distinct from omission', async () => {
  render(<Editor />);
  await select('inherited', 'null');
  await select('priority', 'null');
  expect(current()).toEqual({ inherited: null, priority: null });
  await select('inherited', 'false');
  await select('priority', 'high');
  expect(current()).toEqual({ inherited: false, priority: 'high' });
  await select('inherited', '—');
  expect(current()).toEqual({ priority: 'high' });
});

it('restores the previous number and clears JSON errors when setting null', () => {
  render(<Editor />);
  fireEvent.change(screen.getByRole('spinbutton', { name: 'amount' }), { target: { value: '0' } });
  fireEvent.click(screen.getByRole('checkbox', { name: 'amount: null' }));
  expect(current().amount).toBeNull();
  fireEvent.click(screen.getByRole('checkbox', { name: 'amount: null' }));
  expect(current().amount).toBe(0);
  fireEvent.change(screen.getByLabelText('options'), { target: { value: '{bad' } });
  expect(screen.getByTestId('errors')).toHaveTextContent('options');
  fireEvent.click(screen.getByRole('checkbox', { name: 'options: null' }));
  expect(current().options).toBeNull();
  expect(screen.getByTestId('errors')).not.toHaveTextContent('options');
});
