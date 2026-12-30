BEGIN TRANSACTION;

INSERT INTO issue_rejects (run_id,number,reason,attempts)
SELECT @run,number,reason,attempts FROM STAGE WHERE outcome='rejected';

IF @ok THEN
  MERGE INTO issues AS target
  USING (SELECT * FROM STAGE WHERE outcome IN ('tagged','reused')) AS incoming
  ON target.number=incoming.number
  WHEN MATCHED AND incoming.updated_at>=target.updated_at THEN UPDATE SET
    title=incoming.title,state=incoming.state,created_at=incoming.created_at,
    updated_at=incoming.updated_at,content_hash=incoming.content_hash,
    reporter_type=incoming.reporter_type,labels=incoming.labels,model=incoming.model,
    prompt_version=incoming.prompt_version,problem_type=incoming.problem_type,
    components=incoming.components,error_text=incoming.error_text,truncated=incoming.truncated,run_id=@run
  WHEN NOT MATCHED THEN INSERT
    (number,title,state,created_at,updated_at,content_hash,reporter_type,labels,model,
     prompt_version,problem_type,components,error_text,truncated,run_id)
    VALUES (incoming.number,incoming.title,incoming.state,incoming.created_at,incoming.updated_at,
     incoming.content_hash,incoming.reporter_type,incoming.labels,incoming.model,incoming.prompt_version,
     incoming.problem_type,incoming.components,incoming.error_text,incoming.truncated,@run);

  IF @initial THEN
    ASSERT (SELECT COUNT(*) FROM issue_cohort)=0 AS 'Cohort already frozen';
    INSERT INTO issue_cohort (number,reporter_type,labels,problem_type,components,prompt_version,model,outcome)
    SELECT number,reporter_type,labels,problem_type,components,prompt_version,model,outcome FROM STAGE;
  END IF;
END IF;

UPDATE issue_runs SET status=IF(@ok,'success','failed'),tagged=@tagged,reused=@reused,
 rejected=@rejected,calls=@calls,input_tokens=@inputs,output_tokens=@outputs,
 metered_calls=@metered,estimated_usd=(@inputs*0.30+@outputs*2.50)/1000000,
 finished_at=CURRENT_TIMESTAMP()
WHERE run_id=@run AND status='reserved';
ASSERT @@row_count=1 AS 'Run must be reserved once';
COMMIT TRANSACTION;
