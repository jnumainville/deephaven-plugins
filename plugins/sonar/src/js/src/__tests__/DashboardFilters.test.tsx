import { act, fireEvent, render, screen } from '@testing-library/react';
import DashboardFilters from '../dashboard/DashboardFilters';
import { linkValueText, mergeFilterValues } from '../dashboard/FilterValues';
import type { LinkTargetProps } from '../dashboard/LinkerEvents';
import type { SonarModel } from '../model/SonarModel';
import type { FilterColumn } from '../model/ViewMessages';

const mockEventHub = { emit: jest.fn() };
let mockInputs: { name: string; type: string; value: string }[] = [];
let mockValidator: ((id: string, column: FilterColumn) => boolean) | undefined;

jest.mock('@deephaven/dashboard', () => ({
  useLayoutManager: () => ({ eventHub: mockEventHub }),
  useDashboardId: () => 'dashboard',
  useDhId: () => 'panel-1',
  usePanelId: () => 'panel-1',
  useAppSelector: (select: (state: unknown) => unknown) => select({}),
}));

jest.mock('@deephaven/dashboard-core-plugins', () => ({
  useDashboardColumnFilters: () => mockInputs,
  getColumnSelectionValidatorForDashboard: () => mockValidator,
}));

const columns: FilterColumn[] = [
  { name: 'Sym', type: 'java.lang.String', required: true },
  { name: 'Size', type: 'long', required: false },
];

/** Return the link target the component registered with the dashboard linker. */
function registeredTarget(): LinkTargetProps {
  const call = mockEventHub.emit.mock.calls.find(
    ([name, , props]) => name === 'LinkerEvent.REGISTER_TARGET' && props
  );
  return call?.[2] as LinkTargetProps;
}

beforeEach(() => {
  mockEventHub.emit.mockClear();
  mockInputs = [];
  mockValidator = undefined;
});

it('merges declared input filters with linked values that override them', () => {
  expect(
    mergeFilterValues(
      columns,
      [
        { name: 'Sym', type: 'java.lang.String', value: 'A' },
        { name: 'Size', type: 'long', value: '' },
        { name: 'Other', type: 'int', value: '1' },
      ],
      new Map([['Size', null]])
    )
  ).toEqual({ Sym: 'A', Size: null });
  expect(linkValueText({ valueOf: () => '9223372036854775807' })).toBe(
    '9223372036854775807'
  );
  expect(linkValueText(1.5)).toBe('1.5');
});

it('sends linked values, falls back on unlink and unregisters on unmount', () => {
  mockInputs = [{ name: 'Sym', type: 'java.lang.String', value: 'A' }];
  const model = { setFilters: jest.fn() } as unknown as SonarModel;
  const { unmount } = render(
    <DashboardFilters model={model} columns={columns} />
  );
  expect(model.setFilters).toHaveBeenLastCalledWith({ Sym: 'A' });
  const target = registeredTarget();
  expect(target.panelId).toBe('panel-1');
  act(() =>
    target.setFilterValues(
      new Map([
        [
          'Sym',
          {
            columnType: 'java.lang.String',
            filterList: [{ value: 'B', text: 'B', startColumnIndex: 0 }],
          },
        ],
      ])
    )
  );
  expect(model.setFilters).toHaveBeenLastCalledWith({ Sym: 'B' });
  act(() => target.unsetFilterValue('Sym', 'java.lang.String'));
  expect(model.setFilters).toHaveBeenLastCalledWith({ Sym: 'A' });
  unmount();
  expect(mockEventHub.emit).toHaveBeenLastCalledWith(
    'LinkerEvent.REGISTER_TARGET',
    'panel-1',
    null
  );
});

it('offers only valid columns while the linker picks an end point', () => {
  mockValidator = (_id, column) => column.name === 'Sym';
  const model = { setFilters: jest.fn() } as unknown as SonarModel;
  render(<DashboardFilters model={model} columns={columns} />);
  expect(screen.queryByRole('button', { name: 'Size' })).toBeNull();
  fireEvent.click(screen.getByRole('button', { name: 'Sym' }));
  expect(mockEventHub.emit).toHaveBeenLastCalledWith(
    'LinkerEvent.LINK_POINT_SELECTED',
    'panel-1',
    columns[0],
    { type: 'chartLink' }
  );
});
