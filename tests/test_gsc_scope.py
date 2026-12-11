from unittest.mock import Mock
import pytest
from megaton.gsc_contract import validate_gsc_options
from megaton.services.gsc_service import GSCService
from megaton.query import validate_query, QueryValidationError


@pytest.mark.parametrize('options', [dict(scope='ai'), dict(type='bogus'), dict(scope='generativeAi',type='image'),
    dict(scope='generativeAi', dimensions=['query']),dict(scope='generativeAi',dimensions=['month']),
    dict(scope='generativeAi', dimension_filter=[{'dimension':'query'}]),dict(scope='generativeAi',metrics=['position']),
    dict(scope='generativeAi',start_date='2026-05-17'),dict(data_state='bogus'),dict(aggregation_type='bogus')])
def test_invalid_options_fail_before_client(options):
    client=Mock()
    service=GSCService(None,client=client)
    args=dict(site_url='https://example.com/',start_date='2026-11-01',end_date='2026-11-30',dimensions=['date'])
    args.update(options)
    with pytest.raises(ValueError):service.query(**args)
    client.searchanalytics.assert_not_called()


def test_ai_paging_payload_and_no_position():
    client=Mock()
    client.searchanalytics.return_value.query.return_value.execute.side_effect=[
        {'rows':[{'keys':['2026-11-01'],'clicks':2,'impressions':10,'ctr':.2}], 'responseAggregationType':'byPage'},
        {'rows':[], 'responseAggregationType':'byPage'}]
    result=GSCService(None,client=client).query('https://example.com/','2026-11-01','2026-11-30',['date'],
        scope='generativeAi',type='web',data_state='final',aggregation_type='auto',row_limit=1)
    assert list(result)==['date','clicks','impressions','ctr']
    assert result.attrs['megaton_query_completeness']['status']=='complete'
    assert [p['start_row'] for p in result.attrs['gsc_pagination']]==[0,1]
    bodies=[call.kwargs['body'] for call in client.searchanalytics.return_value.query.call_args_list]
    assert all(b['scope']=='generativeAi' and b['type']=='web' and b['dataState']=='final' and b['aggregationType']=='auto' for b in bodies)


def test_query_contract_accepts_no_dimensions_for_totals_and_rejects_query_filter():
    params=dict(schema_version='1.0',source='gsc',site_url='https://example.com/',
        date_range={'start':'2026-11-01','end':'2026-11-30'},dimensions=[],scope='generativeAi',type='web')
    assert validate_query(params)['scope']=='generativeAi'
    with pytest.raises(QueryValidationError):validate_query({**params,'filter_d':'query=@foo'})
    assert 'scope' not in validate_query({k:v for k,v in params.items() if k not in {'scope','type'}})


def test_overall_missing_position_is_not_zero_filled():
    client=Mock()
    client.searchanalytics.return_value.query.return_value.execute.return_value={'rows':[
        {'keys':['x'],'clicks':1,'impressions':10,'ctr':.1}]}
    result=GSCService(None,client=client).query('https://example.com/','2026-11-01','2026-11-30',['page'])
    assert 'position' not in result


def test_ai_missing_metrics_is_failure_not_zero():
    client=Mock()
    client.searchanalytics.return_value.query.return_value.execute.return_value={'rows':[{'keys':['x'],'impressions':10}]}
    with pytest.raises(ValueError,match='metrics'):
        GSCService(None,client=client).query('https://example.com/','2026-11-01','2026-11-30',['page'],scope='generativeAi')


@pytest.mark.parametrize('type',['web','webMultimodal','discover'])
def test_supported_ai_search_types(type):
    validate_gsc_options(scope='generativeAi',type=type,dimensions=['date','page','country','device'])


def test_core_query_route_passes_scope_to_notebook_facade():
    import pandas as pd
    from megaton.query import run_query
    client=Mock()
    client.search.run.return_value=Mock(df=pd.DataFrame({'clicks':[1],'impressions':[10],'ctr':[.1]}))
    params=dict(schema_version='1.0',source='gsc',site_url='https://example.com/',
        date_range={'start':'2026-11-01','end':'2026-11-30'},dimensions=[],scope='generativeAi',type='web',
        data_state='final',aggregation_type='auto')
    result=run_query(params,client=client)
    assert 'position' not in result.df
    assert all(client.search.run.call_args.kwargs[k]==params[k] for k in ('scope','type','data_state','aggregation_type'))


def test_installed_cli_validates_ai_request_without_auth(tmp_path,capsys):
    import json
    from megaton.cli import main
    path=tmp_path/'request.json'
    params=dict(schema_version='1.0',source='gsc',site_url='https://example.com/',
        date_range={'start':'2026-11-01','end':'2026-11-30'},dimensions=['date'],scope='generativeAi',type='web')
    path.write_text(json.dumps(params))
    assert main(['query','--params',str(path),'--validate-only'])==0
    assert json.loads(capsys.readouterr().out)['validated']
